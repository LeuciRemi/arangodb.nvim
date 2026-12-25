--- Interactive AQL editor, result buffers, pagination, and history UI.
local M = {}

local browser_ui = require("arangodb.browser.ui")
local client = require("arangodb.client")
local core = require("arangodb.core")
local errors = require("arangodb.errors")
local history = require("arangodb.aql_history")
local json = require("arangodb.json")
local library = require("arangodb.aql_library")
local result_view = require("arangodb.aql_result")
local utils = require("arangodb.utils")

local session_sequence = 0
local sessions = {}
local setup_bind_actions
local open_library
local save_named

local diagnostic_namespace = vim.api.nvim_create_namespace("arangodb.nvim.aql")
local modification_keywords = { "insert", "update", "replace", "remove", "upsert" }
local CLOSED_CURSOR_MESSAGE = "The AQL cursor is closed; execute the query again to read more pages"
local position_pattern = "at position (%d+):(%d+)"

local function options()
  return require("arangodb.config").get().aql or {}
end

local function keymaps()
  return require("arangodb.config").get().aql_keymaps or {}
end

local function picker_keymaps()
  return require("arangodb.config").get().picker_keymaps or {}
end

local function valid_buffer(buf)
  return type(buf) == "number" and vim.api.nvim_buf_is_valid(buf)
end

local function buffer_text(buf)
  return table.concat(vim.api.nvim_buf_get_lines(buf, 0, -1, false), "\n")
end

local function set_buffer_text(buf, text, keep_modified)
  local modifiable = vim.bo[buf].modifiable
  local readonly = vim.bo[buf].readonly
  vim.bo[buf].readonly = false
  vim.bo[buf].modifiable = true
  vim.api.nvim_buf_set_lines(buf, 0, -1, false, vim.split(text, "\n", { plain = true }))
  if not keep_modified then
    vim.bo[buf].modified = false
  end
  vim.bo[buf].modifiable = modifiable
  vim.bo[buf].readonly = readonly
end

local function bind_vars_text(bind_vars)
  if type(bind_vars) == "table" and vim.tbl_isempty(bind_vars) then
    bind_vars = vim.empty_dict()
  end
  return utils.json_pretty(bind_vars or vim.empty_dict())
end

local function notify_error(err, title)
  core.notify_error(err, title or "ArangoDB AQL")
end

local function set_local_keymap(buf, mode, lhs, callback, desc)
  if type(lhs) ~= "string" or lhs == "" then
    return
  end
  vim.keymap.set(mode, lhs, callback, { buffer = buf, desc = desc, silent = true })
end

local function parse_bind_vars(session)
  local value = vim.deepcopy(session.bind_vars or {})
  if valid_buffer(session.bind_buf) then
    local text = vim.trim(buffer_text(session.bind_buf))
    if text == "" then
      text = "{}"
    end
    if text:sub(1, 1) ~= "{" then
      error("AQL bind variables must be a JSON object", 0)
    end
    local ok, decoded = pcall(json.decode, text)
    if not ok or type(decoded) ~= "table" then
      error("Invalid AQL bind variables JSON", 0)
    end
    value = decoded
  end
  session.bind_vars = vim.deepcopy(value)
  return value
end

-- Trim a buffer slice and remember the 0-based buffer position of its first character.
local function trimmed_source(text, line, col)
  local trimmed = vim.trim(text)
  if trimmed == "" then
    return { text = "", line = line, col = col }
  end
  local leading = text:sub(1, text:find("%S") - 1)
  local _, newlines = leading:gsub("\n", "")
  if newlines == 0 then
    return { text = trimmed, line = line, col = col + #leading }
  end
  return { text = trimmed, line = line + newlines, col = #(leading:match("[^\n]*$") or "") }
end

local function query_lines(buf, first, last)
  local lines = vim.api.nvim_buf_get_lines(buf, first - 1, last, false)
  return trimmed_source(table.concat(lines, "\n"), first - 1, 0)
end

local function full_query(session)
  return trimmed_source(buffer_text(session.query_buf), 0, 0)
end

local function visual_query(session)
  local anchor = vim.fn.getpos("v")
  local cursor = vim.api.nvim_win_get_cursor(0)
  local start_row, start_col = anchor[2], math.max(anchor[3] - 1, 0)
  local end_row, end_col = cursor[1], cursor[2]
  if start_row > end_row or (start_row == end_row and start_col > end_col) then
    start_row, end_row = end_row, start_row
    start_col, end_col = end_col, start_col
  end
  local mode = vim.fn.mode(1):sub(1, 1)
  if mode == "V" or mode == "\22" then
    return query_lines(session.query_buf, start_row, end_row)
  end
  local lines = vim.api.nvim_buf_get_text(session.query_buf, start_row - 1, start_col, end_row - 1, end_col + 1, {})
  return trimmed_source(table.concat(lines, "\n"), start_row - 1, start_col)
end

local function require_query(source)
  local text = type(source) == "table" and source.text or source
  if type(text) ~= "string" or vim.trim(text) == "" then
    error("AQL query is empty", 0)
  end
  return vim.trim(text)
end

-- Read the 1-based line and column reported by an ArangoDB syntax error.
local function error_position(err)
  local message = type(err) == "table" and err.message or err
  if type(message) ~= "string" then
    return nil
  end
  local line, column = message:match(position_pattern)
  if not line then
    return nil
  end
  return tonumber(line), tonumber(column), message
end

local function clear_query_diagnostic(session)
  if valid_buffer(session.query_buf) then
    vim.diagnostic.reset(diagnostic_namespace, session.query_buf)
  end
end

-- Report a failed AQL request and mark its position inside the query buffer.
local function report_query_error(session, source, err)
  notify_error(err)
  local line, column, message = error_position(err)
  if not line or not valid_buffer(session.query_buf) then
    return
  end
  local origin = type(source) == "table" and source or {}
  local lnum = (origin.line or 0) + line - 1
  if lnum < 0 or lnum >= vim.api.nvim_buf_line_count(session.query_buf) then
    return
  end
  local col = (line == 1 and (origin.col or 0) or 0) + math.max(column - 1, 0)
  local text = vim.api.nvim_buf_get_lines(session.query_buf, lnum, lnum + 1, false)[1] or ""
  vim.diagnostic.set(diagnostic_namespace, session.query_buf, {
    {
      lnum = lnum,
      col = math.min(col, #text),
      -- The server position is relative to the text sent, not to the buffer.
      message = (message:gsub("%s+at position %d+:%d+%s*$", "")),
      severity = vim.diagnostic.severity.ERROR,
      source = "ArangoDB",
    },
  })
end

local function close_cursor(session)
  if session.cursor_id then
    client.close_cursor_async(session.config, session.cursor_id)
    session.cursor_id = nil
  end
end

local function cancel_request(session, notify)
  session.request_generation = (session.request_generation or 0) + 1
  if session.request and session.request.cancel then
    session.request.cancel()
  end
  session.request = nil
  if notify then
    vim.notify("AQL request cancelled", vim.log.levels.INFO, { title = "ArangoDB AQL" })
  end
end

local function reset_operation(session)
  cancel_request(session, false)
  close_cursor(session)
end

local function request(session, start, callback)
  cancel_request(session, false)
  clear_query_diagnostic(session)
  local generation = session.request_generation
  local completed = false
  local ok, handle = pcall(start, function(err, data)
    completed = true
    if session.request_generation ~= generation or not valid_buffer(session.query_buf) then
      return
    end
    session.request = nil
    if err == nil then
      clear_query_diagnostic(session)
    end
    callback(err, data)
  end)
  if not ok then
    session.request = nil
    callback(handle)
    return
  end
  if not completed then
    session.request = handle
  end
end

local function result_direction()
  local split = options().result_split or "auto"
  if split == "auto" then
    return vim.o.columns >= 160 and "right" or "bottom"
  end
  return split
end

local function find_window(buf)
  local windows = valid_buffer(buf) and vim.fn.win_findbuf(buf) or {}
  return windows[1]
end

local function find_window_in_tab(buf, tabpage)
  if not valid_buffer(buf) then
    return nil
  end
  for _, win in ipairs(vim.api.nvim_tabpage_list_wins(tabpage)) do
    if vim.api.nvim_win_get_buf(win) == buf then
      return win
    end
  end
end

local function window_role(win)
  return vim.w[win].arangodb_aql_role
end

local function set_window_role(win, role)
  vim.w[win].arangodb_aql_role = role
end

local function find_query_window(tabpage, exclude)
  local fallback
  for _, win in ipairs(vim.api.nvim_tabpage_list_wins(tabpage)) do
    if win ~= exclude then
      if window_role(win) == "query" then
        return win
      end
      local buf = vim.api.nvim_win_get_buf(win)
      if not fallback and vim.b[buf].arangodb_aql and window_role(win) ~= "bind_vars" then
        fallback = win
      end
    end
  end
  return fallback
end

local function is_bind_window(win)
  local buf = vim.api.nvim_win_get_buf(win)
  return window_role(win) == "bind_vars" or vim.b[buf].arangodb_aql_bind_vars == true
end

local function find_bind_window(tabpage, exclude)
  for _, win in ipairs(vim.api.nvim_tabpage_list_wins(tabpage)) do
    if win ~= exclude and is_bind_window(win) then
      return win
    end
  end
end

local function render_page(session, index)
  local page = session.pages[index]
  if not page then
    return
  end
  session.page_index = index
  local envelope = {
    database = session.config.database,
    mode = session.mode,
    page = index,
    count = session.total_count,
    hasMore = page.hasMore == true,
    cached = page.cached,
    result = page.result or {},
    extra = page.extra,
  }
  M.render_result(session, envelope)
end

local function notify_busy()
  vim.notify("An AQL request is already in progress", vim.log.levels.INFO, { title = "ArangoDB AQL" })
end

-- After a transport failure the server may already have moved the cursor, so
-- reading it again could silently skip rows. Drop it instead.
local function drop_uncertain_cursor(session, err)
  if errors.is(err, "transport") then
    close_cursor(session)
  end
end

-- Append a cursor page to the session exactly like interactive pagination does.
local function append_page(session, data)
  if data.hasMore == true and (type(data.id) ~= "string" or data.id == "") and not session.cursor_id then
    return "ArangoDB returned an incomplete AQL cursor response"
  end
  session.cursor_id = data.hasMore == true and (data.id or session.cursor_id) or nil
  session.pages[#session.pages + 1] = data
  return nil
end

-- Fetch every remaining cursor page without changing the displayed page.
local function fetch_pages(session, callback)
  local last = session.pages[#session.pages]
  if not last or last.hasMore ~= true then
    callback(nil)
    return
  end
  if not session.cursor_id then
    callback(CLOSED_CURSOR_MESSAGE)
    return
  end
  request(session, function(done)
    return client.next_aql_page_async(session.config, session.cursor_id, done)
  end, function(err, data)
    if err then
      drop_uncertain_cursor(session, err)
      callback(err)
      return
    end
    local incomplete = append_page(session, data)
    if incomplete then
      callback(incomplete)
      return
    end
    fetch_pages(session, callback)
  end)
end

-- Merge the rows of every fetched page into a single export envelope.
local function all_pages_envelope(session)
  local rows = {}
  for _, page in ipairs(session.pages) do
    for _, row in ipairs(page.result or {}) do
      rows[#rows + 1] = row
    end
  end
  return {
    database = session.config.database,
    mode = session.mode,
    page = 1,
    count = session.total_count or #rows,
    hasMore = false,
    result = rows,
  }
end

local function next_page(session)
  if session.request then
    notify_busy()
    return
  end
  if session.page_index < #session.pages then
    render_page(session, session.page_index + 1)
    return
  end
  local current = session.pages[session.page_index]
  if not current or current.hasMore ~= true then
    vim.notify("No next AQL result page", vim.log.levels.INFO)
    return
  end
  if not session.cursor_id then
    notify_error(CLOSED_CURSOR_MESSAGE)
    return
  end
  request(session, function(done)
    return client.next_aql_page_async(session.config, session.cursor_id, done)
  end, function(err, data)
    if err then
      drop_uncertain_cursor(session, err)
      notify_error(err)
      return
    end
    local incomplete = append_page(session, data)
    if incomplete then
      notify_error(incomplete)
      return
    end
    render_page(session, #session.pages)
  end)
end

local function prev_page(session)
  if session.page_index <= 1 then
    vim.notify("No previous AQL result page", vim.log.levels.INFO)
    return
  end
  render_page(session, session.page_index - 1)
end

local function setup_result_actions(session, buf)
  vim.api.nvim_buf_create_user_command(buf, "ArangoAqlNextPage", function()
    next_page(session)
  end, { desc = "Show the next AQL result page" })
  vim.api.nvim_buf_create_user_command(buf, "ArangoAqlPrevPage", function()
    prev_page(session)
  end, { desc = "Show the previous AQL result page" })
  vim.api.nvim_buf_create_user_command(buf, "ArangoAqlResultFormat", function(command_opts)
    local format = command_opts.args ~= "" and command_opts.args
      or (session.result_format == "table" and "json" or "table")
    if format ~= "json" and format ~= "table" then
      notify_error("AQL result format must be `json` or `table`")
      return
    end
    session.result_format = format
    if session.current_result then
      M.render_result(session, session.current_result)
    end
  end, {
    nargs = "?",
    complete = function()
      return { "json", "table" }
    end,
    desc = "Switch the AQL result between JSON and table formats",
  })
  vim.api.nvim_buf_create_user_command(buf, "ArangoAqlExport", function(command_opts)
    local function write(path, envelope)
      local overwrite = false
      if result_view.path_exists(path) then
        overwrite = vim.fn.confirm(
          string.format("Overwrite existing AQL export?\n%s", vim.fn.fnamemodify(vim.fn.expand(path), ":p")),
          "&Overwrite\n&Cancel",
          2
        ) == 1
        if not overwrite then
          return
        end
      end
      local ok, exported = pcall(result_view.export, envelope, path, { overwrite = overwrite })
      if not ok then
        notify_error(exported, "ArangoDB AQL Export")
        return
      end
      vim.notify("AQL result exported to " .. exported, vim.log.levels.INFO)
    end
    local function export(path)
      if not path or vim.trim(path) == "" then
        return
      end
      path = vim.trim(path)
      -- Decide from what is displayed: session.mode already names a request that may have failed.
      local shown = session.current_result
      local rows = shown and (shown.mode == "execute" or shown.mode == "profile")
      if not command_opts.bang or not rows then
        write(path, shown or {})
        return
      end
      if session.request then
        notify_busy()
        return
      end
      fetch_pages(session, function(err)
        if err then
          notify_error(err, "ArangoDB AQL Export")
          return
        end
        write(path, all_pages_envelope(session))
      end)
    end
    if command_opts.args ~= "" then
      export(command_opts.args)
    else
      vim.ui.input({ prompt = "Export result (.json, .csv, .md): " }, export)
    end
  end, {
    nargs = "?",
    complete = "file",
    bang = true,
    desc = "Export the current AQL result page, or every page with a bang",
  })
  local maps = keymaps()
  set_local_keymap(buf, "n", maps.next_page, function()
    next_page(session)
  end, "Next AQL Result Page")
  set_local_keymap(buf, "n", maps.prev_page, function()
    prev_page(session)
  end, "Previous AQL Result Page")
  set_local_keymap(buf, "n", maps.result_format, function()
    session.result_format = session.result_format == "table" and "json" or "table"
    if session.current_result then
      M.render_result(session, session.current_result)
    end
  end, "Toggle AQL Result Format")
  set_local_keymap(buf, "n", maps.export, function()
    vim.cmd("ArangoAqlExport")
  end, "Export AQL Result")
end

local function ensure_result_buffer(session)
  if valid_buffer(session.result_buf) then
    return session.result_buf
  end
  local buf = vim.api.nvim_create_buf(false, true)
  session.result_buf = buf
  pcall(
    vim.api.nvim_buf_set_name,
    buf,
    string.format("arangodb-aql-result://%s/%d", session.config.database, session.id)
  )
  vim.bo[buf].buftype = "nofile"
  vim.bo[buf].bufhidden = "wipe"
  vim.bo[buf].swapfile = false
  -- Undo would keep the text of every page rendered so far.
  vim.bo[buf].undolevels = -1
  vim.bo[buf].filetype = "json"
  vim.bo[buf].modifiable = false
  vim.bo[buf].readonly = true
  vim.b[buf].arangodb_aql_query_buf = session.query_buf
  setup_result_actions(session, buf)
  vim.api.nvim_create_autocmd("BufWipeout", {
    buffer = buf,
    once = true,
    callback = function()
      if session.result_buf == buf then
        session.result_buf = nil
        cancel_request(session, false)
        close_cursor(session)
      end
    end,
  })
  return buf
end

--- Render a JSON value in the adaptive, read-only result split.
function M.render_result(session, value)
  local buf = ensure_result_buffer(session)
  session.current_result = value
  local text, filetype = result_view.render(value, session.result_format or options().result_format or "json")
  set_buffer_text(buf, text)
  vim.bo[buf].filetype = filetype
  local result_win = find_window(buf)
  if not result_win then
    local query_win = find_window(session.query_buf) or vim.api.nvim_get_current_win()
    vim.api.nvim_set_current_win(query_win)
    if result_direction() == "right" then
      vim.cmd("belowright vsplit")
    else
      vim.cmd("belowright split")
    end
    result_win = vim.api.nvim_get_current_win()
    vim.api.nvim_win_set_buf(result_win, buf)
    if vim.api.nvim_win_is_valid(query_win) then
      vim.api.nvim_set_current_win(query_win)
    end
  end
end

local function history_entry(session, query, bind_vars)
  local ok, err = pcall(history.add, {
    connection = session.connection,
    database = session.config.database,
    query = query,
    bind_vars = bind_vars,
  })
  if not ok then
    vim.notify(tostring(err), vim.log.levels.WARN, { title = "ArangoDB AQL History" })
  end
end

local function write_collections(plan)
  local names = {}
  for _, collection in ipairs((plan or {}).collections or {}) do
    if type(collection) == "table" and collection.type ~= "read" and collection.name then
      names[#names + 1] = collection.name
    end
  end
  table.sort(names)
  return names
end

-- Report whether the query text may modify data; whole words, case-insensitive.
local function may_modify(query)
  local lowered = query:lower()
  for _, keyword in ipairs(modification_keywords) do
    if lowered:find("%f[%w_]" .. keyword .. "%f[^%w_]") then
      return true
    end
  end
  return false
end

local function execute(session, source, profile)
  local ok, bind_vars = pcall(parse_bind_vars, session)
  if not ok then
    notify_error(bind_vars)
    return
  end
  local query_ok, query = pcall(require_query, source)
  if not query_ok then
    notify_error(query)
    return
  end

  local function run(plan)
    local modification = type(plan) == "table" and plan.isModificationQuery == true
    if modification then
      local collections = write_collections(plan)
      local target = #collections > 0 and ("\nCollections: " .. table.concat(collections, ", ")) or ""
      local answer = vim.fn.confirm(
        string.format("Execute a data-modifying AQL query in %s?%s", session.config.database, target),
        "&Execute\n&Cancel",
        2
      )
      if answer ~= 1 then
        return
      end
    end

    history_entry(session, query, bind_vars)
    session.mode = profile and "profile" or "execute"
    request(session, function(done)
      local opts = options()
      return client.execute_aql_async(session.config, query, bind_vars, {
        batch_size = opts.batch_size,
        cursor_ttl = opts.cursor_ttl,
        max_runtime = opts.max_runtime,
        profile = profile,
        modification = modification,
      }, done)
    end, function(err, data)
      if err then
        report_query_error(session, source, err)
        return
      end
      if data.hasMore == true and (type(data.id) ~= "string" or data.id == "") then
        notify_error("ArangoDB returned an incomplete AQL cursor response")
        return
      end
      session.pages = { data }
      session.page_index = 1
      session.total_count = data.count
      session.cursor_id = data.hasMore == true and data.id or nil
      render_page(session, 1)
    end)
  end

  reset_operation(session)
  if not may_modify(query) then
    run(nil)
    return
  end
  request(session, function(done)
    return client.explain_aql_async(session.config, query, bind_vars, done)
  end, function(err, explanation)
    if err then
      report_query_error(session, source, err)
      return
    end
    run(explanation.plan)
  end)
end

local function inspect_query(session, mode, source)
  local query_ok, query = pcall(require_query, source)
  if not query_ok then
    notify_error(query)
    return
  end
  local bind_vars = {}
  if mode == "explain" then
    local ok, value = pcall(parse_bind_vars, session)
    if not ok then
      notify_error(value)
      return
    end
    bind_vars = value
  end
  reset_operation(session)
  request(session, function(done)
    if mode == "validate" then
      return client.validate_aql_async(session.config, query, done)
    end
    return client.explain_aql_async(session.config, query, bind_vars, done)
  end, function(err, data)
    if err then
      report_query_error(session, source, err)
      return
    end
    session.mode = mode
    session.pages = {}
    session.page_index = 0
    session.total_count = nil
    M.render_result(session, {
      database = session.config.database,
      mode = mode,
      response = data,
    })
  end)
end

local function ensure_bind_buffer(session)
  if valid_buffer(session.bind_buf) then
    return session.bind_buf
  end
  local buf = vim.api.nvim_create_buf(false, true)
  session.bind_buf = buf
  pcall(
    vim.api.nvim_buf_set_name,
    buf,
    string.format("arangodb-aql-bindvars://%s/%d", session.config.database, session.id)
  )
  vim.bo[buf].buftype = "acwrite"
  vim.bo[buf].bufhidden = "hide"
  vim.bo[buf].swapfile = false
  vim.bo[buf].filetype = "json"
  vim.bo[buf].modifiable = true
  vim.b[buf].arangodb_aql_query_buf = session.query_buf
  vim.b[buf].arangodb_aql_bind_vars = true
  set_buffer_text(buf, bind_vars_text(session.bind_vars))
  vim.api.nvim_create_autocmd("BufWriteCmd", {
    buffer = buf,
    callback = function()
      local ok, value = pcall(parse_bind_vars, session)
      if not ok then
        notify_error(value, "ArangoDB AQL Bind Variables")
        return
      end
      session.bind_vars = value
      vim.bo[buf].modified = false
      vim.notify("AQL bind variables updated", vim.log.levels.INFO)
    end,
  })
  vim.api.nvim_create_autocmd("BufWipeout", {
    buffer = buf,
    once = true,
    callback = function()
      if session.bind_buf == buf then
        local ok, value = pcall(parse_bind_vars, session)
        if ok then
          session.bind_vars = value
        end
        session.bind_buf = nil
      end
    end,
  })
  setup_bind_actions(session, buf)
  return buf
end

local function show_bind_vars(session, focus)
  local buf = ensure_bind_buffer(session)
  local tabpage = vim.api.nvim_get_current_tabpage()
  local query_win = find_window_in_tab(session.query_buf, tabpage)
  if not query_win then
    return
  end
  local original_win = vim.api.nvim_get_current_win()
  local relocated_query = false
  if window_role(query_win) == "bind_vars" then
    local main_win = find_query_window(tabpage, query_win)
    if main_win then
      vim.api.nvim_win_set_buf(main_win, session.query_buf)
      query_win = main_win
      relocated_query = true
    else
      set_window_role(query_win, "query")
    end
  end
  set_window_role(query_win, "query")
  local bind_win = find_window_in_tab(buf, tabpage) or find_bind_window(tabpage, query_win)
  if bind_win then
    if vim.api.nvim_win_get_buf(bind_win) ~= buf then
      vim.api.nvim_win_set_buf(bind_win, buf)
    end
  else
    vim.api.nvim_set_current_win(query_win)
    vim.cmd("belowright 10split")
    bind_win = vim.api.nvim_get_current_win()
    vim.api.nvim_win_set_buf(bind_win, buf)
  end
  set_window_role(bind_win, "bind_vars")
  for _, win in ipairs(vim.api.nvim_tabpage_list_wins(tabpage)) do
    if win ~= bind_win and win ~= query_win and is_bind_window(win) then
      pcall(vim.api.nvim_win_close, win, true)
    end
  end
  if focus then
    vim.api.nvim_set_current_win(bind_win)
  elseif relocated_query then
    vim.api.nvim_set_current_win(query_win)
  elseif vim.api.nvim_win_is_valid(original_win) and vim.api.nvim_win_get_tabpage(original_win) == tabpage then
    vim.api.nvim_set_current_win(original_win)
  else
    vim.api.nvim_set_current_win(query_win)
  end
end

local function open_bind_vars(session)
  show_bind_vars(session, true)
end

local function restore_history(session, entry)
  if not valid_buffer(session.query_buf) then
    return false
  end
  if session.attached and vim.bo[session.query_buf].modified then
    local answer = vim.fn.confirm(
      "Replace unsaved changes in attached AQL file?\n" .. vim.api.nvim_buf_get_name(session.query_buf),
      "&Replace\n&Cancel",
      2
    )
    if answer ~= 1 then
      return false
    end
  end
  if not session.attached or buffer_text(session.query_buf) ~= entry.query then
    set_buffer_text(session.query_buf, entry.query, session.attached)
  end
  session.bind_vars = vim.deepcopy(entry.bind_vars or {})
  if valid_buffer(session.bind_buf) then
    set_buffer_text(session.bind_buf, bind_vars_text(session.bind_vars))
  end
  local win = find_window(session.query_buf)
  if win then
    vim.api.nvim_set_current_win(win)
  end
  return true
end

-- Snacks list shared by AQL history and the named-query library.
-- `source` supplies entries(), item(entry), restore(entry), delete(entry),
-- the empty message and labels; confirm_delete, clear and deleted are optional.
local function saved_query_picker(source)
  local entries = source.entries()
  if #entries == 0 then
    vim.notify(source.empty, vim.log.levels.INFO)
    return
  end
  local ok, snacks = pcall(require, "snacks")
  if not ok then
    notify_error("`folke/snacks.nvim` is required to browse " .. source.subject)
    return
  end

  local items = {}
  local function rebuild()
    items = {}
    for _, entry in ipairs(entries) do
      local item = source.item(entry)
      items[#items + 1] = { text = item.text, preview = item.preview, entry = entry }
    end
  end
  rebuild()

  local function selected_entry(item)
    local selected = item and (item.item or item)
    return selected and selected.entry
  end

  local function reload(picker)
    entries = source.entries()
    rebuild()
    if #items == 0 then
      browser_ui.close_picker(picker)
      vim.notify(source.empty, vim.log.levels.INFO)
      return
    end
    browser_ui.refresh_picker(picker)
  end

  local function open_actions(picker, item)
    if not selected_entry(item) then
      return
    end
    local choices = {
      { label = source.restore_label, action = "arango_saved_query_restore" },
      { label = source.delete_label, action = "arango_saved_query_delete" },
    }
    if source.clear then
      choices[#choices + 1] = { label = "Clear history", action = "arango_saved_query_clear" }
    end
    vim.schedule(function()
      vim.ui.select(
        choices,
        browser_ui.select_options({
          prompt = source.title .. " actions",
          format_item = function(choice)
            return choice.label
          end,
        }),
        function(choice)
          if choice and not picker.closed then
            browser_ui.execute_action(picker, choice.action)
          end
        end
      )
    end)
  end

  local maps = picker_keymaps()
  snacks.picker({
    title = source.title,
    finder = function()
      return function(cb)
        for _, item in ipairs(items) do
          cb(item)
        end
      end
    end,
    format = "text",
    preview = "preview",
    confirm = function(picker, item)
      local entry = selected_entry(item)
      if not entry then
        return
      end
      picker:close()
      source.restore(entry)
    end,
    actions = {
      arango_saved_query_actions = function(picker, item)
        open_actions(picker, item)
      end,
      arango_saved_query_restore = function(picker, item)
        local entry = selected_entry(item)
        if not entry then
          return
        end
        browser_ui.close_picker(picker)
        source.restore(entry)
      end,
      arango_saved_query_delete = function(picker, item)
        local entry = selected_entry(item)
        if not entry or (source.confirm_delete and not source.confirm_delete(entry)) then
          return
        end
        local delete_ok, removed = pcall(source.delete, entry)
        if not delete_ok then
          notify_error(removed, source.warning_title)
          return
        end
        if removed then
          if source.deleted then
            source.deleted(entry)
          end
          reload(picker)
        end
      end,
      arango_saved_query_clear = function(picker)
        if not source.clear then
          return
        end
        local answer = vim.fn.confirm(string.format("Clear %d AQL history entries?", #entries), "&Clear\n&Cancel", 2)
        if answer ~= 1 then
          return
        end
        local clear_ok, removed = pcall(source.clear)
        if not clear_ok then
          notify_error(removed, source.warning_title)
          return
        end
        if removed and removed > 0 then
          vim.notify(string.format("Cleared %d AQL history entries", removed), vim.log.levels.INFO)
        end
        entries = source.entries()
        rebuild()
        browser_ui.close_picker(picker)
      end,
    },
    win = {
      input = { keys = browser_ui.picker_key(maps.execute, "arango_saved_query_actions", { "n", "i" }, "Actions") },
      list = { keys = browser_ui.picker_key(maps.execute, "arango_saved_query_actions", { "n" }, "Actions") },
    },
  })
end

local function open_history(session)
  saved_query_picker({
    title = "ArangoDB AQL History",
    subject = "AQL history",
    warning_title = "ArangoDB AQL History",
    empty = "AQL history is empty",
    restore_label = "Restore",
    delete_label = "Delete entry",
    entries = function()
      local entries, warning = history.load()
      if warning then
        vim.notify(warning, vim.log.levels.WARN, { title = "ArangoDB AQL History" })
      end
      return entries
    end,
    item = function(entry)
      local first_line = vim.split(entry.query, "\n", { plain = true })[1] or ""
      return {
        text = string.format("%s  %s  %s", entry.timestamp or "", entry.database or "?", first_line),
        preview = table.concat({
          "Connection: " .. tostring(entry.connection or "?"),
          "Database: " .. tostring(entry.database or "?"),
          "Timestamp: " .. tostring(entry.timestamp or "?"),
          "",
          entry.query,
          "",
          "Bind variables",
          bind_vars_text(entry.bind_vars),
        }, "\n"),
      }
    end,
    restore = function(entry)
      restore_history(session, entry)
    end,
    delete = function(entry)
      return history.remove(entry)
    end,
    clear = function()
      return history.clear()
    end,
  })
end

save_named = function(session)
  local query_ok, query = pcall(require_query, full_query(session))
  if not query_ok then
    notify_error(query, "ArangoDB AQL Library")
    return
  end
  local bind_ok, bind_vars = pcall(parse_bind_vars, session)
  if not bind_ok then
    notify_error(bind_vars, "ArangoDB AQL Library")
    return
  end
  vim.ui.input({ prompt = "Named AQL query: ", default = session.library_name }, function(name)
    name = type(name) == "string" and vim.trim(name) or ""
    if name == "" then
      return
    end
    local identity = { name = name, connection = session.connection, database = session.config.database }
    if library.find(identity) then
      local answer = vim.fn.confirm(string.format('Overwrite named AQL query "%s"?', name), "&Overwrite\n&Cancel", 2)
      if answer ~= 1 then
        return
      end
    end
    local ok, saved = pcall(library.put, {
      name = name,
      connection = session.connection,
      database = session.config.database,
      query = query,
      bind_vars = bind_vars,
    })
    if not ok then
      notify_error(saved, "ArangoDB AQL Library")
      return
    end
    session.library_name = saved.name
    vim.notify("Saved named AQL query: " .. saved.name, vim.log.levels.INFO)
  end)
end

open_library = function(session)
  saved_query_picker({
    title = "Named AQL queries (" .. session.config.database .. ")",
    subject = "named AQL queries",
    warning_title = "ArangoDB AQL Library",
    empty = "No named AQL queries for " .. session.config.database,
    restore_label = "Load",
    delete_label = "Delete",
    entries = function()
      local entries, warning = library.load()
      if warning then
        vim.notify(warning, vim.log.levels.WARN, { title = "ArangoDB AQL Library" })
      end
      return vim.tbl_filter(function(entry)
        return entry.database == session.config.database
          and (entry.connection == nil or entry.connection == session.connection)
      end, entries)
    end,
    item = function(entry)
      local first = vim.split(entry.query, "\n", { plain = true })[1] or ""
      return {
        text = string.format("%s  %s", entry.name, first),
        preview = table.concat({
          "Name: " .. tostring(entry.name),
          "Connection: " .. tostring(entry.connection or "?"),
          "Database: " .. tostring(entry.database or "?"),
          "",
          entry.query,
          "",
          "Bind variables",
          bind_vars_text(entry.bind_vars),
        }, "\n"),
      }
    end,
    restore = function(entry)
      if restore_history(session, entry) then
        session.library_name = entry.name
      end
    end,
    confirm_delete = function(entry)
      return vim.fn.confirm("Delete named query " .. entry.name .. "?", "&No\n&Yes", 1) == 2
    end,
    delete = function(entry)
      return library.remove(entry)
    end,
    deleted = function(entry)
      vim.notify("Deleted named AQL query: " .. entry.name, vim.log.levels.INFO)
    end,
  })
end

local function command_query(session, command_opts)
  return query_lines(session.query_buf, command_opts.line1, command_opts.line2)
end

setup_bind_actions = function(session, buf)
  local function add_command(name, callback, desc)
    vim.api.nvim_buf_create_user_command(buf, name, callback, { desc = desc })
  end
  add_command("ArangoAqlExecute", function()
    execute(session, full_query(session), false)
  end, "Execute the associated AQL query")
  add_command("ArangoAqlValidate", function()
    inspect_query(session, "validate", full_query(session))
  end, "Validate the associated AQL query")
  add_command("ArangoAqlExplain", function()
    inspect_query(session, "explain", full_query(session))
  end, "Explain the associated AQL query")
  add_command("ArangoAqlProfile", function()
    execute(session, full_query(session), true)
  end, "Profile the associated AQL query")
  add_command("ArangoAqlBindVars", function()
    open_bind_vars(session)
  end, "Edit AQL bind variables")
  add_command("ArangoAqlHistory", function()
    open_history(session)
  end, "Browse AQL history")
  add_command("ArangoAqlLibrary", function()
    open_library(session)
  end, "Browse named AQL queries")
  add_command("ArangoAqlSave", function()
    save_named(session)
  end, "Save the associated AQL query by name")
  add_command("ArangoAqlCancel", function()
    cancel_request(session, session.request ~= nil)
    close_cursor(session)
  end, "Cancel the active AQL operation")

  local maps = keymaps()
  set_local_keymap(buf, "n", maps.execute, function()
    execute(session, full_query(session), false)
  end, "Execute AQL Query")
  set_local_keymap(buf, "n", maps.validate, function()
    inspect_query(session, "validate", full_query(session))
  end, "Validate AQL Query")
  set_local_keymap(buf, "n", maps.explain, function()
    inspect_query(session, "explain", full_query(session))
  end, "Explain AQL Query")
  set_local_keymap(buf, "n", maps.profile, function()
    execute(session, full_query(session), true)
  end, "Profile AQL Query")
  set_local_keymap(buf, "n", maps.bind_vars, function()
    open_bind_vars(session)
  end, "Edit AQL Bind Variables")
  set_local_keymap(buf, "n", maps.history, function()
    open_history(session)
  end, "Browse AQL History")
  set_local_keymap(buf, "n", maps.library, function()
    open_library(session)
  end, "Browse Named AQL Queries")
  set_local_keymap(buf, "n", maps.save, function()
    save_named(session)
  end, "Save Named AQL Query")
  set_local_keymap(buf, "n", maps.cancel, function()
    cancel_request(session, session.request ~= nil)
    close_cursor(session)
  end, "Cancel AQL Operation")
end

local function setup_query_actions(session)
  local buf = session.query_buf
  local function add_query_command(name, action, desc)
    vim.api.nvim_buf_create_user_command(buf, name, function(command_opts)
      action(command_query(session, command_opts))
    end, { range = "%", desc = desc })
  end
  add_query_command("ArangoAqlExecute", function(query)
    execute(session, query, false)
  end, "Execute the current AQL query")
  add_query_command("ArangoAqlValidate", function(query)
    inspect_query(session, "validate", query)
  end, "Validate the current AQL query")
  add_query_command("ArangoAqlExplain", function(query)
    inspect_query(session, "explain", query)
  end, "Explain the current AQL query")
  add_query_command("ArangoAqlProfile", function(query)
    execute(session, query, true)
  end, "Profile the current AQL query")
  vim.api.nvim_buf_create_user_command(buf, "ArangoAqlBindVars", function()
    open_bind_vars(session)
  end, { desc = "Edit AQL bind variables" })
  vim.api.nvim_buf_create_user_command(buf, "ArangoAqlHistory", function()
    open_history(session)
  end, { desc = "Browse AQL history" })
  vim.api.nvim_buf_create_user_command(buf, "ArangoAqlLibrary", function()
    open_library(session)
  end, { desc = "Browse named AQL queries" })
  vim.api.nvim_buf_create_user_command(buf, "ArangoAqlSave", function()
    save_named(session)
  end, { desc = "Save the current AQL query by name" })
  vim.api.nvim_buf_create_user_command(buf, "ArangoAqlCancel", function()
    cancel_request(session, session.request ~= nil)
    close_cursor(session)
  end, { desc = "Cancel the active AQL operation" })

  local maps = keymaps()
  set_local_keymap(buf, "n", maps.execute, function()
    execute(session, full_query(session), false)
  end, "Execute AQL Query")
  set_local_keymap(buf, "x", maps.execute, function()
    execute(session, visual_query(session), false)
  end, "Execute Selected AQL")
  set_local_keymap(buf, { "n", "x" }, maps.validate, function()
    inspect_query(session, "validate", vim.fn.mode(1):sub(1, 1) == "n" and full_query(session) or visual_query(session))
  end, "Validate AQL Query")
  set_local_keymap(buf, { "n", "x" }, maps.explain, function()
    inspect_query(session, "explain", vim.fn.mode(1):sub(1, 1) == "n" and full_query(session) or visual_query(session))
  end, "Explain AQL Query")
  set_local_keymap(buf, { "n", "x" }, maps.profile, function()
    execute(session, vim.fn.mode(1):sub(1, 1) == "n" and full_query(session) or visual_query(session), true)
  end, "Profile AQL Query")
  set_local_keymap(buf, "n", maps.bind_vars, function()
    open_bind_vars(session)
  end, "Edit AQL Bind Variables")
  set_local_keymap(buf, "n", maps.history, function()
    open_history(session)
  end, "Browse AQL History")
  set_local_keymap(buf, "n", maps.library, function()
    open_library(session)
  end, "Browse Named AQL Queries")
  set_local_keymap(buf, "n", maps.save, function()
    save_named(session)
  end, "Save Named AQL Query")
  set_local_keymap(buf, "n", maps.cancel, function()
    cancel_request(session, session.request ~= nil)
    close_cursor(session)
  end, "Cancel AQL Operation")
end

local function cleanup(session)
  cancel_request(session, false)
  close_cursor(session)
  sessions[session.query_buf] = nil
  for _, buf in ipairs({ session.bind_buf, session.result_buf }) do
    if valid_buffer(buf) then
      pcall(vim.api.nvim_buf_delete, buf, { force = true })
    end
  end
end

local function current_tab_has_aql_session()
  for _, win in ipairs(vim.api.nvim_tabpage_list_wins(0)) do
    local buf = vim.api.nvim_win_get_buf(win)
    if sessions[buf] or vim.b[buf].arangodb_aql_query_buf then
      return true
    end
  end
  return false
end

local function create_session(config, connection, opts)
  opts = opts or {}
  local attached = type(opts.buf) == "number" and vim.api.nvim_buf_is_valid(opts.buf)
  local buf = attached and opts.buf or vim.api.nvim_create_buf(true, false)
  if sessions[buf] then
    return sessions[buf]
  end
  local open_in_new_tab = not attached and current_tab_has_aql_session()
  session_sequence = session_sequence + 1
  local session = {
    id = session_sequence,
    config = vim.deepcopy(config),
    connection = connection or config.database,
    query_buf = buf,
    bind_vars = vim.deepcopy(opts.bind_vars or {}),
    pages = {},
    page_index = 0,
    request_generation = 0,
    result_format = options().result_format or "json",
    attached = attached,
  }
  sessions[buf] = session
  if not attached then
    pcall(vim.api.nvim_buf_set_name, buf, string.format("arangodb-aql://%s/%d.aql", config.database, session.id))
    vim.bo[buf].buftype = "nofile"
    vim.bo[buf].bufhidden = "hide"
    vim.bo[buf].swapfile = false
  end
  vim.bo[buf].buflisted = true
  vim.bo[buf].filetype = "aql"
  vim.bo[buf].modifiable = true
  vim.b[buf].arangodb_aql = true
  vim.b[buf].arangodb_aql_database = config.database
  vim.b[buf].arangodb_aql_connection = session.connection
  if opts.query ~= nil then
    set_buffer_text(buf, opts.query)
  elseif not attached then
    set_buffer_text(buf, "")
  end
  setup_query_actions(session)
  vim.api.nvim_create_autocmd("BufWipeout", {
    buffer = buf,
    once = true,
    callback = function()
      cleanup(session)
    end,
  })
  if open_in_new_tab then
    vim.cmd("tab sbuffer " .. buf)
  else
    vim.api.nvim_set_current_buf(buf)
  end
  session.tabpage = vim.api.nvim_get_current_tabpage()
  set_window_role(vim.api.nvim_get_current_win(), "query")
  open_bind_vars(session)
  local query_win = find_window(buf)
  if query_win then
    vim.api.nvim_set_current_win(query_win)
  end
  if opts.open_library then
    vim.schedule(function()
      if valid_buffer(session.query_buf) then
        open_library(session)
      end
    end)
  end
  vim.api.nvim_create_autocmd("BufEnter", {
    buffer = buf,
    callback = function()
      show_bind_vars(session, false)
    end,
  })
  return session
end

local function open_item(item, opts)
  local ok, config = pcall(core.resolve_connection, item)
  if not ok then
    notify_error(config)
    return
  end
  if not config then
    notify_error("Invalid ArangoDB connection URL for " .. tostring(item.name or "selected connection"))
    return
  end
  return create_session(config, item.name, opts)
end

--- Open a new AQL editor session, selecting a database when needed.
function M.open(opts)
  opts = opts or {}
  if type(opts.config) == "table" then
    return create_session(opts.config, opts.connection or opts.config.database, opts)
  end
  if type(opts.database) == "string" and opts.database ~= "" then
    local item = core.find_database(opts.database)
      or {
        name = opts.database,
        url = core.arango_url(opts.database),
      }
    return open_item(item, opts)
  end
  local items = core.available_databases()
  if #items == 0 then
    notify_error("No ArangoDB database configured")
    return
  end
  vim.ui.select(
    items,
    browser_ui.select_options({
      prompt = "Arango database for AQL",
      format_item = function(item)
        return item.name
      end,
    }),
    function(item)
      if item then
        open_item(item, opts)
      end
    end
  )
end

--- Attach AQL commands and bind variables to the current real .aql buffer.
function M.attach(opts)
  opts = vim.tbl_extend("force", opts or {}, { buf = (opts and opts.buf) or vim.api.nvim_get_current_buf() })
  if vim.bo[opts.buf].filetype ~= "aql" and vim.fn.fnamemodify(vim.api.nvim_buf_get_name(opts.buf), ":e") ~= "aql" then
    notify_error("ArangoAqlAttach must be run from an .aql buffer")
    return
  end
  if sessions[opts.buf] then
    return sessions[opts.buf]
  end
  if type(opts.config) == "table" then
    return create_session(opts.config, opts.connection or opts.config.database, opts)
  end
  if type(opts.database) == "string" and opts.database ~= "" then
    local item = core.find_database(opts.database)
      or {
        name = opts.database,
        url = core.arango_url(opts.database),
      }
    return open_item(item, opts)
  end
  local items = core.available_databases()
  if #items == 0 then
    notify_error("No ArangoDB database configured")
    return
  end
  vim.ui.select(
    items,
    browser_ui.select_options({
      prompt = "Attach .aql file to database",
      format_item = function(item)
        return item.name
      end,
    }),
    function(item)
      if item then
        open_item(item, opts)
      end
    end
  )
end

--- Open an AQL editor and immediately browse the named-query library.
function M.open_library(opts)
  opts = vim.tbl_extend("force", opts or {}, { open_library = true })
  return M.open(opts)
end

--- Return an editor session for tests and internal integrations.
function M.session(buf)
  return sessions[buf]
end

return M
