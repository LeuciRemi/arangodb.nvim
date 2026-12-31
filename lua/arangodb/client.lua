--- ArangoDB HTTP client helpers used by the picker and document buffers.
local M = {}

local async = require("arangodb.async")
local cache = require("arangodb.cache")
local core = require("arangodb.core")
local errors = require("arangodb.errors")
local json = require("arangodb.json")
local transport = require("arangodb.client.transport")
local utils = require("arangodb.utils")

local function plugin_options()
  return require("arangodb.config").get()
end

-- Copying a large collection legitimately outlives `http_timeout`; it stays cancellable.
local COPY_TIMEOUT = 3600000

local function cache_ttl()
  return plugin_options().cache_ttl or 0
end

local function trim_message(value)
  if type(value) ~= "string" then
    return value
  end
  return vim.trim(value)
end

-- Keep credentials out of cache keys without calling Vimscript functions. Client
-- requests may start from a Snacks/libuv fast event, where vim.fn.sha256() is not
-- allowed. Two independent 32-bit rolling hashes are sufficient for this
-- process-local cache namespace and remain stable in every Neovim context.
local function credential_fingerprint(value)
  value = tostring(value)
  local first = 5381
  local second = 2166136261
  for index = 1, #value do
    local byte = value:byte(index)
    first = (first * 33 + byte) % 4294967296
    second = (second * 65599 + byte) % 4294967296
  end
  return string.format("%08x%08x", first, second)
end

local function connection_cache_prefix(config)
  local password_fingerprint = config.password and credential_fingerprint(config.password) or ""
  return table.concat({
    tostring(config.scheme),
    tostring(config.host),
    tostring(config.port),
    tostring(config.database),
    tostring(config.user),
    password_fingerprint,
  }, "\0") .. "\0"
end

local function cache_key(config, resource)
  return connection_cache_prefix(config) .. resource
end

local function invalidate_cache(config)
  cache.invalidate(connection_cache_prefix(config), true)
end

local server_request = transport.server_request
local database_request = transport.database_request
local database_request_async = transport.database_request_async

local function split_document_id(document_id)
  local collection, key = tostring(document_id):match("^([^/]+)/(.+)$")
  if not collection or not key then
    error("Invalid document id: " .. tostring(document_id))
  end
  return collection, key
end

local function document_path(collection, key)
  return string.format("/_api/document/%s/%s", core.url_encode(collection), core.url_encode(key))
end

local function collection_path(collection)
  return string.format("/_api/collection/%s", core.url_encode(collection))
end

local function index_path(index_id)
  local collection, identifier = tostring(index_id):match("^([^/]+)/(.+)$")
  if not collection or not identifier then
    error("Invalid index id: " .. tostring(index_id))
  end
  return string.format("/_api/index/%s/%s", core.url_encode(collection), core.url_encode(identifier))
end

local function collection_type_label(collection_type)
  if collection_type == 2 then
    return "document"
  end
  if collection_type == 3 then
    return "edge"
  end
  return tostring(collection_type or "unknown")
end

local function collection_status_label(status)
  local labels = {
    [1] = "newborn",
    [2] = "unloaded",
    [3] = "loaded",
    [4] = "loading",
    [5] = "deleted",
    [6] = "corrupted",
  }
  return labels[status] or tostring(status or "unknown")
end

local function collection_size_bytes(figures)
  if type(figures) ~= "table" then
    return nil
  end

  local document_size = type(figures.documentsSize) == "number" and figures.documentsSize or nil
  local index_size = type(figures.indexSize) == "number" and figures.indexSize
    or type(figures.indexesSize) == "number" and figures.indexesSize
    or type(figures.indexes) == "table" and type(figures.indexes.size) == "number" and figures.indexes.size
    or nil

  if document_size or index_size then
    return (document_size or 0) + (index_size or 0)
  end

  local size = 0
  local found = false
  local function add(value)
    if type(value) == "number" then
      size = size + value
      found = true
    end
  end

  if type(figures.alive) == "table" then
    add(figures.alive.size)
  end
  if type(figures.dead) == "table" then
    add(figures.dead.size)
  end
  if type(figures.indexes) == "table" and utils.is_list(figures.indexes) then
    for _, index in ipairs(figures.indexes) do
      if type(index) == "table" then
        add(index.size)
      end
    end
  end

  return found and size or nil
end

local function wrap_document(document, database)
  local document_id = document._id
  return {
    database = database,
    id = document_id,
    key = document._key,
    collection = type(document_id) == "string" and document_id:match("^([^/]+)/") or nil,
    document = document,
    preview = utils.json_pretty(document),
  }
end

local function get_document_raw(config, collection, key)
  return database_request(config, "GET", document_path(collection, key))
end

local function get_collection_count(config, collection)
  local data = database_request(config, "GET", collection_path(collection) .. "/count")
  return data.count or 0
end

--- Execute an AQL query and transparently read every cursor page.
local function run_aql(config, query, bind_vars, batch_size)
  local payload = {
    query = query,
    batchSize = batch_size or plugin_options().aql_batch_size or 1000,
    count = true,
  }
  if bind_vars and not vim.tbl_isempty(bind_vars) then
    payload.bindVars = bind_vars
  end

  local data = database_request(config, "POST", "/_api/cursor", payload)
  local result = {}
  vim.list_extend(result, data.result or {})

  local extra = data.extra
  local cursor_id = data.id
  while data.hasMore do
    if not cursor_id or cursor_id == "" then
      error("ArangoDB returned an incomplete cursor response")
    end
    local cursor_path = "/_api/cursor/" .. core.url_encode(cursor_id)
    local fetched, page = pcall(database_request, config, "PUT", cursor_path)
    if not fetched then
      -- Release the server cursor instead of leaking it, then report the real failure.
      pcall(database_request, config, "DELETE", cursor_path)
      error(page, 0)
    end
    data = page
    vim.list_extend(result, data.result or {})
    if extra == nil then
      extra = data.extra
    end
    cursor_id = data.id or cursor_id
  end

  return {
    result = result,
    count = #result,
    extra = extra,
  }
end

--- Collect escaped dotted field paths from sampled documents for the filter picker.
local function collect_field_paths(value, prefix, result, depth, max_depth)
  prefix = prefix or ""
  result = result or {}
  depth = depth or 0
  max_depth = max_depth or plugin_options().max_field_depth or 4

  if depth >= max_depth or type(value) ~= "table" or utils.is_list(value) then
    return result
  end

  for key, nested in pairs(value) do
    local segment = utils.escape_field_segment(key)
    local path = prefix ~= "" and (prefix .. "." .. segment) or segment
    result[path] = true
    if type(nested) == "table" and not utils.is_list(nested) then
      collect_field_paths(nested, path, result, depth + 1, max_depth)
    end
  end

  return result
end

local function extract_value(document, field_path)
  if not field_path or field_path == "*" then
    return document
  end

  local value = document
  for _, part in ipairs(utils.field_path_segments(field_path)) do
    if type(value) ~= "table" then
      return nil
    end
    value = value[part]
  end

  return value
end

--- Convert a dotted field path into a safe AQL expression.
local function field_expression(field_path)
  if not field_path or field_path == "*" then
    return "doc"
  end

  local expression = "doc"
  for _, part in ipairs(utils.field_path_segments(field_path)) do
    expression = expression .. "[" .. vim.json.encode(part) .. "]"
  end

  return expression
end

local function related_field_paths(field)
  if type(field) == "table" then
    if vim.tbl_isempty(field) then
      error("Missing field")
    end
    return field
  end

  if not field or field == "" then
    error("Missing field")
  end

  return { field }
end

local function related_filter_clause(fields)
  local clauses = {}

  for _, field_name in ipairs(related_field_paths(fields)) do
    if field_name == "_key" or field_name == "_id" then
      -- Always strings: a direct lookup uses the primary index instead of a scan.
      clauses[#clauses + 1] = string.format("doc.%s IN @values", field_name)
    else
      local expression = field_expression(field_name)
      clauses[#clauses + 1] = string.format(
        "((IS_ARRAY(%s) AND LENGTH(FOR entry IN %s FILTER POSITION(@values, TO_STRING(entry)) LIMIT 1 RETURN 1) > 0) OR POSITION(@values, TO_STRING(%s)))",
        expression,
        expression,
        expression
      )
    end
  end

  return table.concat(clauses, " OR ")
end

local function related_search_values(value)
  local values = {}
  local seen = {}

  local function add(item)
    if item == nil or item == "" then
      return
    end

    local text = json.text(item)
    if seen[text] then
      return
    end

    seen[text] = true
    values[#values + 1] = text
  end

  if type(value) == "table" and utils.is_list(value) then
    for _, item in ipairs(value) do
      add(item)
    end
  else
    add(value)
  end

  if #values == 0 then
    error("Missing value")
  end

  return values
end

local function truncate_text(value, max_length)
  max_length = max_length or plugin_options().truncate_length or 120

  local text
  if type(value) == "string" then
    text = json.text(value)
  elseif value == vim.NIL then
    text = "null"
  elseif value == nil then
    text = "null"
  else
    text = json.encode(value)
  end

  text = text:gsub("\n", " "):gsub("\r", " ")
  text = vim.trim(text)
  if #text <= max_length then
    return text
  end
  -- Cut before the character holding the first dropped byte, never inside it.
  return text:sub(1, max_length - 1 + vim.str_utf_start(text, max_length)) .. "..."
end

local function related_field_value_text(document, fields)
  local items = {}

  for _, field_name in ipairs(related_field_paths(fields)) do
    local value = extract_value(document, field_name)
    if value ~= nil then
      items[#items + 1] = string.format("%s=%s", field_name, truncate_text(value, 48))
    end
  end

  return table.concat(items, " | ")
end

--- List the databases visible to the authenticated user.
function M.list_databases(config)
  local data = server_request(config, "GET", "/_db/_system/_api/database/user")
  local databases = data.result or {}
  table.sort(databases)
  return databases
end

--- Return collection metadata enriched with labels used by the picker preview.
function M.list_collection_details(config)
  local key = cache_key(config, "collections")
  local cached = cache.get(key)
  if cached then
    return cached
  end

  local data = database_request(config, "GET", "/_api/collection")
  local collections = {}

  for _, item in ipairs(data.result or {}) do
    if plugin_options().show_system_collections or not item.isSystem then
      collections[#collections + 1] = {
        name = item.name,
        id = item.id,
        global_id = item.globallyUniqueId,
        type = collection_type_label(item.type),
        status = collection_status_label(item.status),
        wait_for_sync = item.waitForSync == true,
        cache_enabled = item.cacheEnabled == true,
        collection = item,
      }
    end
  end

  table.sort(collections, function(left, right)
    return left.name < right.name
  end)
  return cache.set(key, collections, cache_ttl())
end

--- Return collection details without blocking the editor.
function M.list_collection_details_async(config, callback)
  local key = cache_key(config, "collections")
  local cached = cache.get(key)
  if cached then
    vim.schedule(function()
      callback(nil, cached)
    end)
    return { cancel = function() end }
  end

  return database_request_async(config, "GET", "/_api/collection", nil, function(err, data)
    if err then
      callback(err)
      return
    end
    local collections = {}
    for _, item in ipairs(data.result or {}) do
      if plugin_options().show_system_collections or not item.isSystem then
        collections[#collections + 1] = {
          name = item.name,
          id = item.id,
          global_id = item.globallyUniqueId,
          type = collection_type_label(item.type),
          status = collection_status_label(item.status),
          wait_for_sync = item.waitForSync == true,
          cache_enabled = item.cacheEnabled == true,
          collection = item,
        }
      end
    end
    table.sort(collections, function(left, right)
      return left.name < right.name
    end)
    callback(nil, cache.set(key, collections, cache_ttl()))
  end)
end

--- Return collection names sorted for the browser picker.
function M.list_collections(config)
  local collections = M.list_collection_details(config)
  local result = {}

  for _, item in ipairs(collections) do
    result[#result + 1] = item.name
  end

  return result
end

--- Return collection names without blocking the editor.
function M.list_collections_async(config, callback)
  return M.list_collection_details_async(config, function(err, collections)
    if err then
      callback(err)
      return
    end
    local result = {}
    for _, item in ipairs(collections) do
      result[#result + 1] = item.name
    end
    callback(nil, result)
  end)
end

--- List named graph definitions without blocking Neovim.
function M.list_graphs_async(config, callback)
  return database_request_async(config, "GET", "/_api/gharial", nil, function(err, data)
    if err then
      callback(err)
      return
    end
    callback(nil, data.graphs or {})
  end)
end

--- Create a named graph definition. Primarily useful for automation and tests.
function M.create_named_graph(config, definition)
  if type(definition) ~= "table" or type(definition.name) ~= "string" then
    error("Named graph definition must contain a name", 0)
  end
  return database_request(config, "POST", "/_api/gharial", definition).graph
end

--- Delete a named graph while retaining its collections by default.
function M.delete_named_graph(config, graph, drop_collections)
  return database_request(
    config,
    "DELETE",
    "/_api/gharial/" .. core.url_encode(graph) .. "?dropCollections=" .. tostring(drop_collections == true)
  )
end

--- Traverse a bounded named graph neighborhood with AQL.
function M.traverse_graph_async(config, graph, start_vertex, opts, callback)
  opts = opts or {}
  local direction = tostring(opts.direction or "ANY"):upper()
  if direction ~= "ANY" and direction ~= "OUTBOUND" and direction ~= "INBOUND" then
    error("Graph direction must be ANY, OUTBOUND, or INBOUND", 0)
  end
  local depth = math.min(math.max(tonumber(opts.depth) or 2, 1), 10)
  depth = math.floor(depth)
  local limit = math.max(math.floor(tonumber(opts.limit) or 100), 1)
  local query = table.concat({
    string.format("FOR vertex, edge, path IN 0..%d %s @start GRAPH %s", depth, direction, vim.json.encode(graph)),
    'OPTIONS { order: "bfs", uniqueVertices: "global" }',
    "LIMIT @limit",
    "RETURN {",
    "  vertex: vertex,",
    "  edge: edge,",
    "  depth: LENGTH(path.edges),",
    "  vertexIds: path.vertices[*]._id",
    "}",
  }, "\n")
  return M.execute_aql_async(config, query, { start = start_vertex, limit = limit + 1 }, {
    batch_size = limit + 1,
    cursor_ttl = 60,
  }, function(err, data)
    if err then
      callback(err)
      return
    end
    local truncated = false
    local result = type(data) == "table" and data.result or nil
    if type(result) == "table" and #result > limit then
      truncated = true
      while #result > limit do
        result[#result] = nil
      end
    end
    if type(data) == "table" then
      data.truncated = truncated
    end
    callback(nil, data)
  end)
end

--- Gather high-level database metrics for the collections overview preview.
function M.database_overview(config, opts)
  opts = opts or {}
  local overview = {
    name = config.database,
    endpoint = string.format("%s:%s", tostring(config.host), tostring(config.port)),
    collections = M.list_collection_details(config),
  }

  overview.collection_count = #overview.collections

  local ok, current = pcall(database_request, config, "GET", "/_api/database/current")
  if ok and type(current) == "table" and type(current.result) == "table" then
    local info = current.result
    overview.id = info.id
    overview.path = info.path
    overview.is_system = info.isSystem == true
    overview.sharding = info.sharding
    overview.replication_factor = info.replicationFactor
    overview.write_concern = info.writeConcern
  else
    overview.info_error = trim_message(current)
  end

  if opts.include_figures ~= true then
    return overview
  end

  local total_documents = 0
  local has_total_documents = false
  local total_size = 0
  local has_total_size = false

  for _, item in ipairs(overview.collections) do
    local ok_figures, figures_data = pcall(database_request, config, "GET", collection_path(item.name) .. "/figures")
    if ok_figures and type(figures_data) == "table" then
      if type(figures_data.count) == "number" then
        item.count = figures_data.count
        total_documents = total_documents + figures_data.count
        has_total_documents = true
      end

      local figures = figures_data.figures
      local size = collection_size_bytes(figures)
      if type(size) == "number" then
        item.size = size
        total_size = total_size + size
        has_total_size = true
      end

      item.engine = type(figures) == "table" and figures.engine or figures_data.engine
    else
      item.figures_error = trim_message(figures_data)
    end
  end

  if has_total_documents then
    overview.total_documents = total_documents
  end
  if has_total_size then
    overview.total_size = total_size
  end

  return overview
end

--- Gather database metadata and optional collection figures without blocking the editor.
function M.database_overview_async(config, opts, callback)
  if type(opts) == "function" then
    callback = opts
    opts = {}
  end
  opts = opts or {}

  local cancelled = false
  local requests = {}

  local function track(request_handle)
    if request_handle then
      requests[#requests + 1] = request_handle
    end
    return request_handle
  end

  local function cancel()
    if cancelled then
      return
    end
    cancelled = true
    for _, request_handle in ipairs(requests) do
      if request_handle.cancel then
        request_handle.cancel()
      end
    end
  end

  local function load_overview(collections)
    if cancelled then
      return
    end

    local overview = {
      name = config.database,
      endpoint = string.format("%s:%s", tostring(config.host), tostring(config.port)),
      collections = vim.deepcopy(collections or {}),
    }
    overview.collection_count = #overview.collections

    local include_figures = opts.include_figures == true
    local pending = 1 + (include_figures and #overview.collections or 0)
    local total_documents = 0
    local total_size = 0
    local has_all_document_counts = true
    local has_all_sizes = true

    local function complete_one()
      if cancelled then
        return
      end
      pending = pending - 1
      if pending > 0 then
        return
      end

      if include_figures and has_all_document_counts then
        overview.total_documents = total_documents
      end
      if include_figures and has_all_sizes then
        overview.total_size = total_size
      end
      callback(nil, overview)
    end

    track(database_request_async(config, "GET", "/_api/database/current", nil, function(err, current)
      if cancelled then
        return
      end
      if err then
        overview.info_error = trim_message(err)
      elseif type(current) == "table" and type(current.result) == "table" then
        local info = current.result
        overview.id = info.id
        overview.path = info.path
        overview.is_system = info.isSystem == true
        overview.sharding = info.sharding
        overview.replication_factor = info.replicationFactor
        overview.write_concern = info.writeConcern
      end
      complete_one()
    end))

    if not include_figures then
      return
    end

    local next_collection = 1
    local active_metrics = 0
    local max_concurrent_metrics = 4

    local function load_next_metrics()
      if cancelled then
        return
      end
      while active_metrics < max_concurrent_metrics and next_collection <= #overview.collections do
        local item = overview.collections[next_collection]
        next_collection = next_collection + 1
        active_metrics = active_metrics + 1

        track(M.collection_metrics_async(config, item.name, function(err, metrics)
          if cancelled then
            return
          end
          active_metrics = active_metrics - 1
          if err then
            item.figures_error = trim_message(err)
            has_all_document_counts = false
            has_all_sizes = false
          else
            item.count = metrics.count
            item.size = metrics.size
            item.engine = metrics.engine

            if type(metrics.count) == "number" then
              total_documents = total_documents + metrics.count
            else
              has_all_document_counts = false
            end
            if type(metrics.size) == "number" then
              total_size = total_size + metrics.size
            else
              has_all_sizes = false
            end
          end
          complete_one()
          load_next_metrics()
        end))
      end
    end

    load_next_metrics()
  end

  if opts.collections ~= nil then
    load_overview(opts.collections)
  else
    track(M.list_collection_details_async(config, function(err, collections)
      if cancelled then
        return
      end
      if err then
        callback(err)
        return
      end
      load_overview(collections)
    end))
  end

  return { cancel = cancel }
end

--- Fetch the expensive figures for one collection on demand.
function M.collection_metrics(config, collection)
  local key = cache_key(config, "metrics:" .. collection)
  local cached = cache.get(key)
  if cached then
    return cached
  end
  local figures_data = database_request(config, "GET", collection_path(collection) .. "/figures")
  local figures = figures_data.figures
  return cache.set(key, {
    count = figures_data.count,
    size = collection_size_bytes(figures),
    engine = type(figures) == "table" and figures.engine or figures_data.engine,
  }, cache_ttl())
end

--- Fetch collection figures asynchronously for lazy picker previews.
function M.collection_metrics_async(config, collection, callback)
  local key = cache_key(config, "metrics:" .. collection)
  local cached = cache.get(key)
  if cached then
    vim.schedule(function()
      callback(nil, cached)
    end)
    return { cancel = function() end }
  end
  return database_request_async(config, "GET", collection_path(collection) .. "/figures", nil, function(err, data)
    if err then
      callback(err)
      return
    end
    local figures = data.figures
    callback(
      nil,
      cache.set(key, {
        count = data.count,
        size = collection_size_bytes(figures),
        engine = type(figures) == "table" and figures.engine or data.engine,
      }, cache_ttl())
    )
  end)
end

--- Sample collection documents to extract candidate field paths for filtering.
function M.list_fields(config, collection, sample_size)
  local sample = math.max(tonumber(sample_size) or 100, 1)
  local key = cache_key(config, string.format("fields:%s:%d", collection, sample))
  local cached = cache.get(key)
  if cached then
    return cached
  end
  local query = "FOR doc IN @@collection LIMIT @sample RETURN doc"
  local data = run_aql(config, query, {
    ["@collection"] = collection,
    sample = sample,
  })
  local fields = {
    _id = true,
    _key = true,
    _rev = true,
  }

  for _, document in ipairs(data.result or {}) do
    collect_field_paths(document, "", fields)
  end

  local result = {}
  for field, _ in pairs(fields) do
    result[#result + 1] = field
  end

  table.sort(result)
  return cache.set(key, result, cache_ttl())
end

--- Sample candidate field paths without blocking the editor.
function M.list_fields_async(config, collection, sample_size, callback)
  local sample = math.max(tonumber(sample_size) or 100, 1)
  local key = cache_key(config, string.format("fields:%s:%d", collection, sample))
  local cached = cache.get(key)
  if cached then
    return async.resolved(callback, cached)
  end

  return database_request_async(config, "POST", "/_api/cursor", {
    query = "FOR doc IN @@collection LIMIT @sample RETURN doc",
    bindVars = { ["@collection"] = collection, sample = sample },
    batchSize = sample,
  }, function(err, data)
    if err then
      callback(err)
      return
    end
    if data.hasMore == true and data.id then
      M.close_cursor_async(config, data.id)
    end
    local fields = { _id = true, _key = true, _rev = true }
    for _, document in ipairs(data.result or {}) do
      collect_field_paths(document, "", fields)
    end
    local result = {}
    for field in pairs(fields) do
      result[#result + 1] = field
    end
    table.sort(result)
    callback(nil, cache.set(key, result, cache_ttl()))
  end)
end

--- Fetch a single document and format it for the editor buffer.
function M.get_document(config, document_id)
  local collection, key = split_document_id(document_id)
  local document = get_document_raw(config, collection, key)
  return wrap_document(document, config.database)
end

--- Fetch a single document without blocking Neovim.
function M.get_document_async(config, document_id, callback)
  local collection, key = split_document_id(document_id)
  return database_request_async(config, "GET", document_path(collection, key), nil, function(err, document)
    if err then
      callback(err)
      return
    end
    callback(nil, wrap_document(document, config.database))
  end)
end

--- Replace an existing document and return the refreshed document payload.
function M.save_document(config, document_id, document, opts)
  if type(document) ~= "table" then
    error("Document payload must be a JSON object")
  end

  if type(document_id) ~= "string" or document_id == "" then
    error("Missing document id")
  end

  local collection, key = split_document_id(document_id)
  if document._id ~= nil and document._id ~= document_id then
    error("Document _id cannot be changed")
  end
  if document._key ~= nil and document._key ~= key then
    error("Document _key cannot be changed")
  end

  opts = opts or {}
  local revision = opts.force ~= true and type(document._rev) == "string" and document._rev or nil
  local headers = revision and { ["If-Match"] = vim.json.encode(revision) } or nil
  local saved = database_request(config, "PUT", document_path(collection, key), document, { headers = headers })
  -- The write is committed at this point: stale metadata must go even when the
  -- refresh below fails, and the caller must hear about the save, not the GET.
  invalidate_cache(config)
  local refreshed, current = pcall(get_document_raw, config, collection, key)
  if not refreshed then
    current = vim.tbl_extend("force", document, {
      _id = saved._id or document._id or document_id,
      _key = saved._key or document._key or key,
      _rev = saved._rev or document._rev,
    })
  end

  return {
    database = config.database,
    id = document_id,
    key = key,
    collection = collection,
    meta = saved,
    document = current,
    preview = utils.json_pretty(current),
  }
end

--- Replace and refresh an existing document without blocking Neovim.
function M.save_document_async(config, document_id, document, opts, callback)
  if type(opts) == "function" then
    callback = opts
    opts = {}
  end
  if type(document) ~= "table" then
    error("Document payload must be a JSON object")
  end
  if type(document_id) ~= "string" or document_id == "" then
    error("Missing document id")
  end

  local collection, key = split_document_id(document_id)
  if document._id ~= nil and document._id ~= document_id then
    error("Document _id cannot be changed")
  end
  if document._key ~= nil and document._key ~= key then
    error("Document _key cannot be changed")
  end

  opts = opts or {}
  local revision = opts.force ~= true and type(document._rev) == "string" and document._rev or nil
  local headers = revision and { ["If-Match"] = vim.json.encode(revision) } or nil
  local task, step = async.sequence(callback)
  step(function(done)
    return database_request_async(config, "PUT", document_path(collection, key), document, done, { headers = headers })
  end, function(saved, next_step, finish)
    invalidate_cache(config)
    next_step(function(done)
      return database_request_async(config, "GET", document_path(collection, key), nil, function(err, current)
        if not err then
          done(nil, current)
          return
        end
        -- The write succeeded: report the sent document when the refresh fails.
        done(
          nil,
          vim.tbl_extend("force", document, {
            _id = saved._id or document._id or document_id,
            _key = saved._key or document._key or key,
            _rev = saved._rev or document._rev,
          })
        )
      end)
    end, function(current)
      finish(nil, {
        database = config.database,
        id = document_id,
        key = key,
        collection = collection,
        meta = saved,
        document = current,
        preview = utils.json_pretty(current),
      })
    end)
  end)
  return task
end

--- Convert a browse sort choice into an AQL SORT expression.
--- Ties are broken by `_key` so that successive LIMIT pages never overlap.
local function sort_expression(sort)
  local expression
  if type(sort) ~= "table" or type(sort.field) ~= "string" or sort.field == "" then
    expression = plugin_options().default_sort or "doc._key ASC"
    if expression:match("^%s*doc%._key%f[^%w_]") then
      return expression
    end
  else
    local direction = tostring(sort.direction or "ASC"):upper() == "DESC" and "DESC" or "ASC"
    expression = field_expression(sort.field) .. " " .. direction
    if sort.field == "_key" then
      return expression
    end
  end
  return expression .. ", doc._key ASC"
end

-- Accented letters have a composed form (one character) and a decomposed form (a
-- letter, then a combining mark). Each entry lists, for one mark, the letter
-- followed by its composed form.
local ACCENTS = {
  ["\204\128"] = "aàeèiìoòuùnǹAÀEÈIÌOÒUÙNǸ", -- grave accent
  ["\204\129"] = "aáeéiíoóuúyýcćlĺnńrŕsśzźgǵAÁEÉIÍOÓUÚYÝCĆLĹNŃRŔSŚZŹGǴ", -- acute accent
  ["\204\130"] = "aâeêiîoôuûcĉgĝhĥjĵsŝwŵyŷAÂEÊIÎOÔUÛCĈGĜHĤJĴSŜWŴYŶ", -- circumflex accent
  ["\204\131"] = "aãnñoõiĩuũAÃNÑOÕIĨUŨ", -- tilde
  ["\204\132"] = "aāeēiīoōuūyȳAĀEĒIĪOŌUŪYȲ", -- macron
  ["\204\134"] = "aăeĕgğiĭoŏuŭAĂEĔGĞIĬOŎUŬ", -- breve
  ["\204\135"] = "cċeėgġzżaȧoȯCĊEĖGĠZŻAȦOȮ", -- dot above
  ["\204\136"] = "aäeëiïoöuüyÿAÄEËIÏOÖUÜYŸ", -- diaeresis
  ["\204\138"] = "aåuůAÅUŮ", -- ring above
  ["\204\139"] = "oőuűOŐUŰ", -- double acute accent
  ["\204\140"] = "cčdďeělľnňrřsštťzžaǎiǐoǒuǔgǧkǩjǰhȟCČDĎEĚLĽNŇRŘSŠTŤZŽAǍIǏOǑUǓGǦKǨHȞ", -- caron
  ["\204\143"] = "aȁeȅiȉoȍrȑuȕAȀEȄIȈOȌRȐUȔ", -- double grave accent
  ["\204\145"] = "aȃeȇiȋoȏrȓuȗAȂEȆIȊOȎRȒUȖ", -- inverted breve
  ["\204\155"] = "oơuưOƠUƯ", -- horn
  ["\204\166"] = "sștțSȘTȚ", -- comma below
  ["\204\167"] = "cçgģkķlļnņrŗsştţeȩCÇGĢKĶLĻNŅRŖSŞTŢEȨ", -- cedilla
  ["\204\168"] = "aąeęiįuųoǫAĄEĘIĮUŲOǪ", -- ogonek
}
local composed_letters, decomposed_letters = {}, {}
for mark, letters in pairs(ACCENTS) do
  for letter, composed in letters:gmatch("(%a)([\194-\244][\128-\191]+)") do
    composed_letters[letter .. mark] = composed
    decomposed_letters[composed] = letter .. mark
  end
end

--- Report whether a character without an accented form can be matched literally.
local function is_literal(char)
  local first, second, third = char:byte(1, -1)
  if #char == 1 then
    return first < 0x80
  elseif #char == 2 then
    local code = (first - 0xC0) * 64 + second - 0x80
    -- Soft hyphens are ignored by CONTAINS, and U+0130 has special case rules.
    return code >= 0xA0 and code < 0x180 and code ~= 0xAD and code ~= 0x130
  elseif #char == 3 then
    local code = (first - 0xE0) * 4096 + (second - 0x80) * 64 + third - 0x80
    -- Dashes, quotes, bullets, ellipsis and the euro sign.
    return (code >= 0x2013 and code <= 0x2026) or code == 0x20AC
  end
  return false
end

--- Build a regular expression matching the text literally, with accents in both
--- forms. Return nil when it could miss a document that CONTAINS finds.
--- Snacks finders call this from a fast event, where Vimscript functions fail.
local function search_pattern(search)
  if not search:find("[\128-\255]") then
    return (search:gsub("%p", "\\%0"))
  end
  local parts = {}
  local index = 1
  while index <= #search do
    local char = search:match("^[%z\1-\127\194-\244][\128-\191]*", index)
    if not char then
      return nil
    end
    index = index + #char
    -- Every mark of the table takes two bytes.
    local composed = composed_letters[char .. search:sub(index, index + 1)]
    if composed then
      char = composed
      index = index + 2
    end
    local decomposed = decomposed_letters[char]
    if decomposed then
      parts[#parts + 1] = "(?:" .. char .. "|" .. decomposed .. ")"
    elseif is_literal(char) then
      parts[#parts + 1] = char:gsub("%p", "\\%0")
    else
      return nil
    end
  end
  return table.concat(parts)
end

--- Build a case-insensitive substring filter over AQL expressions.
--- A regular expression avoids preparing a collation search for every row. LIKE is
--- unsuitable: it misses very long values and some line breaks.
local function search_clause(expressions, search, bind_vars)
  local pattern = search_pattern(search)
  local template = pattern and "REGEX_TEST(TO_STRING(%s), @search, true)"
    or "CONTAINS(LOWER(TO_STRING(%s)), LOWER(@search))"
  bind_vars.search = pattern or search
  local clauses = vim.tbl_map(function(expression)
    return (template:gsub("%%s", function()
      return expression
    end))
  end, expressions)
  return "FILTER " .. table.concat(clauses, " OR ")
end

--- Build the FOR/FILTER/SORT clauses shared by browse queries and AQL handoff.
local function browse_query_parts(collection, field, search, sort)
  local bind_vars = { ["@collection"] = collection }
  local query_lines = { "FOR doc IN @@collection" }
  if search ~= "" then
    query_lines[#query_lines + 1] = search_clause({ field_expression(field) }, search, bind_vars)
  end
  query_lines[#query_lines + 1] = "SORT " .. sort_expression(sort)
  return query_lines, bind_vars
end

--- Build the AQL text and bind variables of a browse view for the AQL editor.
function M.browse_query(collection, field, search, sort, limit)
  local query_lines, bind_vars = browse_query_parts(collection, field, search or "", sort)
  bind_vars.limit = math.max(tonumber(limit) or 50, 1)
  vim.list_extend(query_lines, {
    "LIMIT @limit",
    "RETURN doc",
  })
  return { query = table.concat(query_lines, "\n"), bind_vars = bind_vars }
end

local function browse_page(data, config, collection, field, search, offset, limit, related)
  local documents = data.result or {}
  local items = {}
  for index = 1, math.min(#documents, limit) do
    local document = documents[index]
    local value = nil
    if not related then
      value = extract_value(document, field)
    end
    items[index] = {
      key = document._key,
      id = document._id,
      field = field,
      field_value = value,
      field_value_text = related and related_field_value_text(document, field) or truncate_text(value),
      preview = utils.json_pretty(document),
    }
  end
  return {
    database = config.database,
    collection = collection,
    field = field,
    search = search,
    offset = offset,
    limit = limit,
    has_more = #documents > limit,
    items = items,
  }
end

--- Request one LIMIT page, plus the collection count when `with_count` is set.
--- Pages keep no server cursor: ArangoDB reads only the rows needed, holds no
--- collection lock between pages, and an aborted page can be requested again.
local function limit_page_async(config, collection, query_lines, bind_vars, offset, limit, with_count, build, callback)
  bind_vars.offset = offset
  bind_vars.limit = limit + 1
  vim.list_extend(query_lines, { "LIMIT @offset, @limit", "RETURN doc" })

  local handles = {}
  local finished = false
  local pending = with_count and 2 or 1
  local page
  local total_count

  local function cancel()
    finished = true
    for _, handle in ipairs(handles) do
      handle.cancel()
    end
  end

  local function complete_one()
    pending = pending - 1
    if finished or pending > 0 then
      return
    end
    finished = true
    page.total_count = total_count
    callback(nil, page)
  end

  handles[1] = database_request_async(config, "POST", "/_api/cursor", {
    query = table.concat(query_lines, "\n"),
    bindVars = bind_vars,
    batchSize = limit + 1,
  }, function(err, data)
    if finished then
      return
    end
    local ok, value
    if not err then
      ok, value = pcall(build, data)
    end
    if not ok then
      cancel()
      callback(err or value)
      return
    end
    page = value
    complete_one()
  end)
  if with_count then
    handles[2] = database_request_async(config, "GET", collection_path(collection) .. "/count", nil, function(err, data)
      -- The total is informative: its failure must not hide the page.
      total_count = not err and data.count or nil
      complete_one()
    end)
  end

  return { cancel = cancel }
end

--- Browse one collection page without blocking Neovim.
function M.browse_collection_async(config, collection, field, search, limit, offset, sort, callback)
  field = field or "_key"
  search = search or ""
  limit = math.max(tonumber(limit) or 50, 1)
  offset = math.max(tonumber(offset) or 0, 0)

  local query_lines, bind_vars = browse_query_parts(collection, field, search, sort)
  return limit_page_async(config, collection, query_lines, bind_vars, offset, limit, search == "", function(data)
    return browse_page(data, config, collection, field, search, offset, limit, false)
  end, callback)
end

--- Build the FOR/FILTER/SORT clauses of a related-document view.
local function related_query_parts(collection, fields, value, search)
  local bind_vars = {
    ["@collection"] = collection,
    values = related_search_values(value),
  }
  local query_lines = {
    "FOR doc IN @@collection",
    "FILTER " .. related_filter_clause(fields),
  }
  if search ~= "" then
    query_lines[#query_lines + 1] = search_clause({ "doc._id", "doc._key" }, search, bind_vars)
  end
  query_lines[#query_lines + 1] = "SORT " .. sort_expression()
  return query_lines, bind_vars
end

--- Browse one related-document page without blocking Neovim.
function M.browse_related_collection_async(config, collection, field, value, search, limit, offset, callback)
  local fields = related_field_paths(field)
  search = search or ""
  limit = math.max(tonumber(limit) or 50, 1)
  offset = math.max(tonumber(offset) or 0, 0)

  local query_lines, bind_vars = related_query_parts(collection, fields, value, search)
  return limit_page_async(config, collection, query_lines, bind_vars, offset, limit, false, function(data)
    return browse_page(data, config, collection, fields, search, offset, limit, true)
  end, callback)
end

--- Best-effort cleanup for an abandoned AQL cursor.
function M.close_cursor_async(config, cursor_id)
  if not cursor_id or cursor_id == "" then
    return
  end
  database_request_async(config, "DELETE", "/_api/cursor/" .. core.url_encode(cursor_id), nil, function() end)
end

local function optional_bind_vars(payload, bind_vars)
  if type(bind_vars) == "table" and not vim.tbl_isempty(bind_vars) then
    payload.bindVars = bind_vars
  end
  return payload
end

--- Validate an AQL query without executing it.
function M.validate_aql_async(config, query, callback)
  return database_request_async(config, "POST", "/_api/query", { query = query }, callback)
end

--- Return the optimized execution plan for an AQL query without executing it.
function M.explain_aql_async(config, query, bind_vars, callback)
  local payload = optional_bind_vars({ query = query }, bind_vars)
  return database_request_async(config, "POST", "/_api/explain", payload, callback)
end

-- A write that outlives the client timeout may still commit on the server.
local function ambiguous_write_error(err)
  if not errors.is(err, "transport") or not err.message:find("timed out", 1, true) then
    return err
  end
  return errors.new(vim.tbl_extend("force", err, {
    message = err.message .. "\nThe server may still complete this write: check the data before running it again.",
  }))
end

--- Execute an AQL query and return its first cursor page without blocking Neovim.
function M.execute_aql_async(config, query, bind_vars, opts, callback)
  opts = opts or {}
  local payload = optional_bind_vars({
    query = query,
    batchSize = math.max(tonumber(opts.batch_size) or 100, 1),
    count = true,
    ttl = math.max(tonumber(opts.cursor_ttl) or 300, 1),
  }, bind_vars)
  local query_options = {}
  if opts.profile == true then
    query_options.profile = 2
  end
  if type(opts.max_runtime) == "number" then
    query_options.maxRuntime = opts.max_runtime
  end
  if not vim.tbl_isempty(query_options) then
    payload.options = query_options
  end

  -- The runtime limit is enforced by the server, so wait slightly longer than it.
  local timeout = math.max(plugin_options().http_timeout or 30000, opts.timeout or 0)
  if type(opts.max_runtime) == "number" then
    timeout = math.max(timeout, math.ceil(opts.max_runtime * 1000) + 5000)
  end
  return database_request_async(config, "POST", "/_api/cursor", payload, function(err, data)
    if opts.modification == true then
      invalidate_cache(config)
      err = ambiguous_write_error(err)
    end
    callback(err, data)
  end, { timeout = timeout })
end

--- Read the next page from an AQL cursor.
function M.next_aql_page_async(config, cursor_id, callback)
  if type(cursor_id) ~= "string" or cursor_id == "" then
    vim.schedule(function()
      callback(errors.new({ kind = "protocol", message = "Missing ArangoDB AQL cursor id" }))
    end)
    return { cancel = function() end }
  end
  return database_request_async(config, "POST", "/_api/cursor/" .. core.url_encode(cursor_id), nil, callback)
end

--- Delete a document by id and return the ArangoDB response metadata.
function M.delete_document(config, document_id)
  local collection, key = split_document_id(document_id)
  local deleted = database_request(config, "DELETE", document_path(collection, key))
  invalidate_cache(config)

  return {
    database = config.database,
    id = document_id,
    key = key,
    collection = collection,
    meta = deleted,
  }
end

--- Delete a document without blocking Neovim.
function M.delete_document_async(config, document_id, callback)
  local collection, key = split_document_id(document_id)
  return database_request_async(config, "DELETE", document_path(collection, key), nil, function(err, deleted)
    if err then
      callback(err)
      return
    end
    invalidate_cache(config)
    callback(nil, {
      database = config.database,
      id = document_id,
      key = key,
      collection = collection,
      meta = deleted,
    })
  end)
end

--- Normalize a draft document before creating it in ArangoDB.
local function sanitize_new_document(collection, document)
  if type(document) ~= "table" then
    error("Document payload must be a JSON object")
  end

  collection = type(collection) == "string" and vim.trim(collection) or ""
  if collection == "" then
    local document_id = type(document._id) == "string" and document._id or nil
    collection = document_id and document_id:match("^([^/]+)/") or ""
  end
  if collection == "" then
    error("Missing collection name")
  end

  local key = type(document._key) == "string" and vim.trim(document._key) or ""
  if key == "" or json.number_text(key) then
    error("Document payload must contain _key")
  end

  local payload = vim.deepcopy(document)
  payload._id = nil
  payload._rev = nil

  return collection, key, payload
end

local function collection_type_code(collection_type)
  local normalized = type(collection_type) == "string" and vim.trim(collection_type):lower() or "document"
  if normalized == "" or normalized == "document" then
    return "document", 2
  end
  if normalized == "edge" then
    return "edge", 3
  end

  error("Collection type must be 'document' or 'edge'")
end

local collection_create_properties = {
  "cacheEnabled",
  "computedValues",
  "distributeShardsLike",
  "keyOptions",
  "numberOfShards",
  "replicationFactor",
  "schema",
  "shardKeys",
  "shardingStrategy",
  "waitForSync",
  "writeConcern",
}

-- Attributes ArangoDB reports for an index but that do not define it. Everything
-- else is forwarded, because valid attributes depend on the type and version.
local index_state_properties = {
  code = true,
  error = true,
  errorMessage = true,
  figures = true,
  id = true,
  isBuilding = true,
  isNewlyCreated = true,
  progress = true,
  selectivityEstimate = true,
  trainingState = true,
}

local function copy_properties(source, names)
  local result = {}
  for _, name in ipairs(names) do
    if source[name] ~= nil and source[name] ~= vim.NIL then
      result[name] = vim.deepcopy(source[name])
    end
  end
  return result
end

local function index_definition(source)
  local result = {}
  for name, value in pairs(source) do
    if not index_state_properties[name] and value ~= vim.NIL then
      result[name] = value
    end
  end
  return result
end

local function collection_create_payload(collection, type_code, properties)
  return vim.tbl_extend(
    "force",
    { name = collection, type = type_code },
    copy_properties(properties or {}, collection_create_properties)
  )
end

--- Return the definitions to create before the documents are copied, then those
--- to create after: a vector index trained without documents stays unusable.
local function copyable_indexes(indexes)
  local before, after = {}, {}
  for _, index in ipairs(indexes or {}) do
    if type(index) == "table" and index.type ~= "primary" and index.type ~= "edge" then
      local list = index.type == "vector" and after or before
      list[#list + 1] = index_definition(index)
    end
  end
  return before, after
end

-- Outside `_key` sharding, ArangoDB generates every document key itself.
local function copy_error(err, source)
  if not errors.is(err, "server") or err.error_num ~= 1466 then
    return err
  end
  return errors.new(vim.tbl_extend("force", err, {
    message = string.format(
      "%s\n%s cannot be duplicated: ArangoDB only accepts existing document keys in collections sharded by _key.",
      err.message,
      source
    ),
  }))
end

-- The target cannot be removed safely here: another client may have created it.
local function creation_error(err, target)
  if not errors.is(err, "transport") then
    return err
  end
  return errors.new(vim.tbl_extend("force", err, {
    message = string.format(
      "%s\nThe collection %s may exist on the server: check it before retrying.",
      err.message,
      target
    ),
  }))
end

--- Return all mutable and immutable properties reported for a collection.
function M.collection_properties(config, collection)
  return database_request(config, "GET", collection_path(collection) .. "/properties")
end

--- Return collection properties without blocking Neovim.
function M.collection_properties_async(config, collection, callback)
  return database_request_async(config, "GET", collection_path(collection) .. "/properties", nil, callback)
end

--- Update the mutable subset of collection properties.
function M.update_collection_properties(config, collection, properties)
  if type(properties) ~= "table" then
    error("Collection properties must be a JSON object")
  end
  local result = database_request(config, "PUT", collection_path(collection) .. "/properties", properties)
  invalidate_cache(config)
  return result
end

--- Update collection properties without blocking Neovim.
function M.update_collection_properties_async(config, collection, properties, callback)
  if type(properties) ~= "table" then
    error("Collection properties must be a JSON object")
  end
  return database_request_async(
    config,
    "PUT",
    collection_path(collection) .. "/properties",
    properties,
    function(err, result)
      if not err then
        invalidate_cache(config)
      end
      callback(err, result)
    end
  )
end

--- List all indexes for a collection.
function M.list_indexes(config, collection)
  local data = database_request(config, "GET", "/_api/index?collection=" .. core.url_encode(collection))
  return data.indexes or {}
end

--- List indexes without blocking Neovim.
function M.list_indexes_async(config, collection, callback)
  return database_request_async(
    config,
    "GET",
    "/_api/index?collection=" .. core.url_encode(collection),
    nil,
    function(err, data)
      callback(err, not err and (data.indexes or {}) or nil)
    end
  )
end

--- Create an index from an ArangoDB index definition.
function M.create_index(config, collection, definition)
  if type(definition) ~= "table" then
    error("Index definition must be a JSON object")
  end
  local result = database_request(
    config,
    "POST",
    "/_api/index?collection=" .. core.url_encode(collection),
    index_definition(definition)
  )
  invalidate_cache(config)
  return result
end

--- Create an index without blocking Neovim.
function M.create_index_async(config, collection, definition, callback, opts)
  if type(definition) ~= "table" then
    error("Index definition must be a JSON object")
  end
  return database_request_async(
    config,
    "POST",
    "/_api/index?collection=" .. core.url_encode(collection),
    index_definition(definition),
    function(err, result)
      if not err then
        invalidate_cache(config)
      end
      callback(err, result)
    end,
    opts
  )
end

--- Delete a non-system index.
function M.delete_index_async(config, index_id, callback)
  return database_request_async(config, "DELETE", index_path(index_id), nil, function(err, result)
    if not err then
      invalidate_cache(config)
    end
    callback(err, result)
  end)
end

--- Insert a new document and return the created payload formatted for editing.
function M.create_document(config, collection, document)
  local target_collection, key, payload = sanitize_new_document(collection, document)
  local created = database_request(config, "POST", "/_api/document/" .. core.url_encode(target_collection), payload)
  invalidate_cache(config)
  local refreshed, current = pcall(get_document_raw, config, target_collection, created._key or key)
  if not refreshed then
    current = vim.tbl_extend("force", payload, {
      _id = created._id,
      _key = created._key or key,
      _rev = created._rev,
    })
  end

  return {
    database = config.database,
    id = current._id,
    key = current._key,
    collection = target_collection,
    meta = created,
    document = current,
    preview = utils.json_pretty(current),
  }
end

--- Insert and refresh a document without blocking Neovim.
function M.create_document_async(config, collection, document, callback)
  local target_collection, key, payload = sanitize_new_document(collection, document)
  local task, step = async.sequence(callback)
  step(function(done)
    return database_request_async(
      config,
      "POST",
      "/_api/document/" .. core.url_encode(target_collection),
      payload,
      done
    )
  end, function(created, next_step, finish)
    invalidate_cache(config)
    next_step(function(done)
      return database_request_async(
        config,
        "GET",
        document_path(target_collection, created._key or key),
        nil,
        function(err, current)
          if not err then
            done(nil, current)
            return
          end
          -- The insert succeeded: report the created document without the refresh.
          done(
            nil,
            vim.tbl_extend("force", payload, {
              _id = created._id,
              _key = created._key or key,
              _rev = created._rev,
            })
          )
        end
      )
    end, function(current)
      finish(nil, {
        database = config.database,
        id = current._id,
        key = current._key,
        collection = target_collection,
        meta = created,
        document = current,
        preview = utils.json_pretty(current),
      })
    end)
  end)
  return task
end

--- Create a collection and normalize the type label for the UI.
function M.create_collection(config, collection, collection_type, properties)
  collection = vim.trim(collection or "")
  if collection == "" then
    error("Missing collection name")
  end

  local normalized_type, type_code = collection_type_code(collection_type)
  local created =
    database_request(config, "POST", "/_api/collection", collection_create_payload(collection, type_code, properties))
  invalidate_cache(config)

  return {
    database = config.database,
    name = created.name or collection,
    type = normalized_type,
    collection = created,
  }
end

--- Create a collection without blocking Neovim.
function M.create_collection_async(config, collection, collection_type, properties, callback, opts)
  if type(properties) == "function" then
    callback = properties
    properties = nil
  end
  collection = vim.trim(collection or "")
  if collection == "" then
    error("Missing collection name")
  end
  local normalized_type, type_code = collection_type_code(collection_type)
  return database_request_async(
    config,
    "POST",
    "/_api/collection",
    collection_create_payload(collection, type_code, properties),
    function(err, created)
      if err then
        callback(err)
        return
      end
      invalidate_cache(config)
      callback(nil, {
        database = config.database,
        name = created.name or collection,
        type = normalized_type,
        collection = created,
      })
    end,
    opts
  )
end

--- Rename a collection and return the updated name.
function M.rename_collection(config, collection, new_name)
  new_name = vim.trim(new_name or "")
  if new_name == "" then
    error("Missing new collection name")
  end
  if new_name == collection then
    error("The new collection name must be different")
  end

  local renamed = database_request(config, "PUT", collection_path(collection) .. "/rename", {
    name = new_name,
  })
  invalidate_cache(config)

  return {
    database = config.database,
    old_name = collection,
    name = renamed.name or new_name,
    collection = renamed,
  }
end

--- Rename a collection without blocking Neovim.
function M.rename_collection_async(config, collection, new_name, callback)
  new_name = vim.trim(new_name or "")
  if new_name == "" then
    error("Missing new collection name")
  end
  if new_name == collection then
    error("The new collection name must be different")
  end
  return database_request_async(
    config,
    "PUT",
    collection_path(collection) .. "/rename",
    { name = new_name },
    function(err, renamed)
      if err then
        callback(err)
        return
      end
      invalidate_cache(config)
      callback(nil, {
        database = config.database,
        old_name = collection,
        name = renamed.name or new_name,
        collection = renamed,
      })
    end
  )
end

--- Remove every document from a collection without deleting the collection itself.
function M.truncate_collection(config, collection)
  local truncated = database_request(config, "PUT", collection_path(collection) .. "/truncate?compact=false")
  invalidate_cache(config)

  return {
    database = config.database,
    name = truncated.name or collection,
    collection = truncated,
  }
end

--- Truncate a collection without blocking Neovim.
function M.truncate_collection_async(config, collection, callback)
  return database_request_async(
    config,
    "PUT",
    collection_path(collection) .. "/truncate?compact=false",
    nil,
    function(err, truncated)
      if err then
        callback(err)
        return
      end
      invalidate_cache(config)
      callback(nil, {
        database = config.database,
        name = truncated.name or collection,
        collection = truncated,
      })
    end
  )
end

--- Delete a collection. This internal helper is also used by integration cleanup.
function M.delete_collection(config, collection)
  local deleted = database_request(config, "DELETE", collection_path(collection))
  invalidate_cache(config)

  return {
    database = config.database,
    name = collection,
    collection = deleted,
  }
end

--- Delete a collection without blocking Neovim.
function M.delete_collection_async(config, collection, callback)
  return database_request_async(config, "DELETE", collection_path(collection), nil, function(err, deleted)
    if err then
      callback(err)
      return
    end
    invalidate_cache(config)
    callback(nil, {
      database = config.database,
      name = collection,
      collection = deleted,
    })
  end)
end

--- Duplicate documents, properties, and non-system indexes without blocking Neovim.
function M.duplicate_collection_async(config, source, target, callback)
  source = vim.trim(source or "")
  target = vim.trim(target or "")
  if source == "" then
    error("Missing source collection name")
  end
  if target == "" then
    error("Missing target collection name")
  end
  if source == target then
    error("The target collection name must be different")
  end

  local active
  local cancelled = false
  local cleaning = false
  local creating = false
  local finished = false
  local target_name
  local task = {}

  local function complete(err, value, report_cancelled)
    if finished or (cancelled and not report_cancelled) then
      return
    end
    finished = true
    active = nil
    callback(err, value)
  end

  local function cleanup(original_error, cancellation)
    if cleaning or finished then
      return
    end
    if not target_name then
      if not cancellation then
        complete(original_error)
      end
      return
    end

    cleaning = true
    local cleanup_completed = false
    local cleanup_ok, cleanup_handle = pcall(M.delete_collection_async, config, target_name, function(cleanup_error)
      cleanup_completed = true
      active = nil
      cleaning = false
      if cleanup_error then
        complete(
          string.format("%s (cleanup also failed: %s)", tostring(original_error), tostring(cleanup_error)),
          nil,
          cancellation or cancelled
        )
      elseif cancellation then
        finished = true
      else
        complete(original_error)
      end
    end)
    if not cleanup_ok then
      cleaning = false
      complete(
        string.format("%s (cleanup also failed: %s)", tostring(original_error), tostring(cleanup_handle)),
        nil,
        cancellation
      )
    elseif not cleanup_completed then
      active = cleanup_handle
    end
  end

  function task.cancel()
    if cancelled or finished then
      return
    end
    cancelled = true
    -- Aborting the creation request would leave a target nobody knows about:
    -- let it finish, then its callback removes the collection.
    if cleaning or creating then
      return
    end
    if active and active.cancel then
      active.cancel()
    end
    active = nil
    if target_name then
      cleanup("Collection duplication cancelled", true)
    end
  end

  local function request_step(starter, on_success)
    if cancelled or cleaning or finished then
      return
    end
    local ok, handle = pcall(starter, function(err, value)
      active = nil
      if cancelled or finished then
        return
      end
      if err then
        cleanup(err)
        return
      end
      local next_ok, next_err = pcall(on_success, value)
      if not next_ok then
        cleanup(next_err)
      end
    end)
    if not ok then
      cleanup(handle)
    else
      active = handle
    end
  end

  local source_collection
  local properties
  local indexes, late_indexes
  request_step(function(done)
    return database_request_async(config, "GET", collection_path(source), nil, done)
  end, function(value)
    source_collection = value
    request_step(function(done)
      return M.collection_properties_async(config, source, done)
    end, function(value_properties)
      properties = value_properties
      request_step(function(done)
        return M.list_indexes_async(config, source, done)
      end, function(value_indexes)
        indexes, late_indexes = copyable_indexes(value_indexes)
        local collection_type = collection_type_label(source_collection.type)
        if collection_type ~= "document" and collection_type ~= "edge" then
          error("Unsupported collection type: " .. tostring(source_collection.type))
        end
        request_step(function(done)
          creating = true
          return M.create_collection_async(config, target, collection_type, properties, function(err, created)
            creating = false
            if cancelled and not err then
              target_name = created.name or target
              cleanup("Collection duplication cancelled", true)
              return
            end
            if cancelled and errors.is(err, "transport") then
              complete(creation_error(err, target), nil, true)
              return
            end
            done(err and creation_error(err, target), created)
          end, { timeout = COPY_TIMEOUT })
        end, function(created)
          target_name = created.name or target
          local function create_indexes(definitions, number, on_success)
            local definition = definitions[number]
            if not definition then
              on_success()
              return
            end
            request_step(function(done)
              return M.create_index_async(config, target_name, definition, done, { timeout = COPY_TIMEOUT })
            end, function()
              create_indexes(definitions, number + 1, on_success)
            end)
          end
          create_indexes(indexes, 1, function()
            request_step(function(done)
              return M.execute_aql_async(
                config,
                table.concat({
                  "FOR doc IN @@source",
                  'INSERT UNSET(doc, "_id", "_rev") INTO @@target',
                }, "\n"),
                {
                  ["@source"] = source,
                  ["@target"] = target_name,
                },
                {
                  batch_size = plugin_options().aql_batch_size or 1000,
                  modification = true,
                  timeout = COPY_TIMEOUT,
                },
                function(err, result)
                  done(err and copy_error(err, source), result)
                end
              )
            end, function(copy_result)
              if copy_result.hasMore == true and copy_result.id then
                M.close_cursor_async(config, copy_result.id)
              end
              create_indexes(late_indexes, 1, function()
                request_step(function(done)
                  return database_request_async(config, "GET", collection_path(target_name) .. "/count", nil, done)
                end, function(count)
                  complete(nil, {
                    database = config.database,
                    source = source,
                    name = target_name,
                    type = collection_type,
                    copied_count = count.count or 0,
                    copied_indexes = #indexes + #late_indexes,
                    collection = created.collection,
                  })
                end)
              end)
            end)
          end)
        end)
      end)
    end)
  end)
  return task
end

--- Duplicate a collection and wait for the result.
function M.duplicate_collection(config, source, target)
  local done, failure, result
  local task = M.duplicate_collection_async(config, source, target, function(err, value)
    done, failure, result = true, err, value
  end)
  local waited = vim.wait(COPY_TIMEOUT, function()
    return done
  end, 10)
  if not waited then
    task.cancel()
    error("Collection duplication interrupted", 0)
  end
  if failure then
    error(failure, 0)
  end
  return result
end

--- Search documents that refer to one or more related ids or keys.
function M.search_related(config, field, value, limit, collection)
  local values = related_search_values(value)
  local matches = {}
  local seen = {}
  local batch_size = math.max(tonumber(limit) or 20, 1)
  local collections = collection and { collection } or M.list_collections(config)
  local fields = related_field_paths(field)
  local filter_clause = related_filter_clause(fields)

  for _, collection_name in ipairs(collections) do
    local query = table.concat({
      "FOR doc IN @@collection",
      "FILTER " .. filter_clause,
      "SORT " .. (plugin_options().default_sort or "doc._key ASC"),
      "LIMIT @limit",
      "RETURN doc",
    }, "\n")

    local result = run_aql(config, query, {
      ["@collection"] = collection_name,
      values = values,
      limit = batch_size,
    }, batch_size)

    for _, document in ipairs(result.result or {}) do
      local document_id = document._id
      if document_id and not seen[document_id] then
        seen[document_id] = true
        matches[#matches + 1] = wrap_document(document, config.database)
      end
    end
  end

  return {
    matches = matches,
  }
end

--- Search reverse relations across one or more collections without blocking Neovim.
function M.search_related_async(config, field, value, limit, collection, callback)
  local values = related_search_values(value)
  local fields = related_field_paths(field)
  local filter_clause = related_filter_clause(fields)
  local batch_size = math.max(tonumber(limit) or 20, 1)
  local task, step, finish = async.sequence(callback)
  local matches = {}
  local seen = {}

  local function search_collections(collections)
    local index = 0
    local function search_next()
      index = index + 1
      local collection_name = collections[index]
      if not collection_name then
        finish(nil, { matches = matches })
        return
      end

      local query = table.concat({
        "FOR doc IN @@collection",
        "FILTER " .. filter_clause,
        "SORT " .. (plugin_options().default_sort or "doc._key ASC"),
        "LIMIT @limit",
        "RETURN doc",
      }, "\n")
      step(function(done)
        return database_request_async(config, "POST", "/_api/cursor", {
          query = query,
          bindVars = {
            ["@collection"] = collection_name,
            values = values,
            limit = batch_size,
          },
          batchSize = batch_size,
        }, done)
      end, function(data)
        if data.hasMore == true and data.id then
          M.close_cursor_async(config, data.id)
        end
        for _, document in ipairs(data.result or {}) do
          if document._id and not seen[document._id] then
            seen[document._id] = true
            matches[#matches + 1] = wrap_document(document, config.database)
          end
        end
        search_next()
      end)
    end
    search_next()
  end

  if collection then
    search_collections({ collection })
  else
    step(function(done)
      return M.list_collections_async(config, done)
    end, search_collections)
  end
  return task
end

--- Browse related documents synchronously.
function M.browse_related_collection(config, collection, field, value, search, offset, limit)
  local fields = related_field_paths(field)
  search = search or ""
  offset = math.max(tonumber(offset) or 0, 0)
  limit = math.max(tonumber(limit) or 50, 1)

  local query_lines, bind_vars = related_query_parts(collection, fields, value, search)
  bind_vars.offset = offset
  bind_vars.limit = limit + 1
  vim.list_extend(query_lines, { "LIMIT @offset, @limit", "RETURN doc" })
  local data = run_aql(config, table.concat(query_lines, "\n"), bind_vars)
  return browse_page(data, config, collection, fields, search, offset, limit, true)
end

--- Browse a collection page and return picker-ready preview items.
function M.browse_collection(config, collection, field, search, offset, limit, sort)
  field = field or "_key"
  search = search or ""
  offset = math.max(tonumber(offset) or 0, 0)
  limit = math.max(tonumber(limit) or 50, 1)

  local query_lines, bind_vars = browse_query_parts(collection, field, search, sort)
  bind_vars.offset = offset
  bind_vars.limit = limit + 1
  vim.list_extend(query_lines, { "LIMIT @offset, @limit", "RETURN doc" })
  local data = run_aql(config, table.concat(query_lines, "\n"), bind_vars)
  local page = browse_page(data, config, collection, field, search, offset, limit, false)
  page.total_count = get_collection_count(config, collection)
  return page
end

return M
