--- Shared utility functions used across ArangoDB modules.
local M = {}

local json = require("arangodb.json")

--- Identify a resolved connection without exposing credentials in buffer names.
function M.connection_id(config, resource_only)
  config = config or {}
  local fields = { config.scheme or "http", config.host or "", tostring(config.port or 8529), config.database or "" }
  if not resource_only then
    fields[#fields + 1] = config.user or vim.NIL
    fields[#fields + 1] = config.password or vim.NIL
  end
  return vim.fn.sha256(vim.json.encode(fields))
end

--- Keep existing buffer names when possible, isolating connections on collision.
function M.connection_buffer_name(name, config)
  local identity = M.connection_id(config)
  local scoped = name .. "?connection=" .. identity
  if vim.fn.bufnr(scoped) ~= -1 then
    return scoped
  end
  local buf = vim.fn.bufnr(name)
  if buf == -1 or vim.b[buf].arangodb_connection_id == identity then
    return name
  end
  return scoped
end

--- Check whether a Lua table is a list (sequential integer keys starting at 1).
function M.is_list(value)
  if vim.islist then
    return vim.islist(value)
  end
  if type(value) ~= "table" then
    return false
  end

  local count = 0
  for key, _ in pairs(value) do
    if type(key) ~= "number" or key < 1 or key % 1 ~= 0 then
      return false
    end
    count = count + 1
  end

  for index = 1, count do
    if value[index] == nil then
      return false
    end
  end

  return true
end

--- Escape a JSON object key for use as one segment of a dotted field path.
function M.escape_field_segment(value)
  return (tostring(value):gsub("\\", "\\\\"):gsub("%.", "\\."))
end

--- Split a dotted field path while honoring escaped dots and backslashes.
function M.field_path_segments(field_path)
  if type(field_path) ~= "string" or field_path == "" then
    error("Invalid field path")
  end

  local segments = {}
  local current = {}
  local escaped = false

  for index = 1, #field_path do
    local char = field_path:sub(index, index)
    if escaped then
      current[#current + 1] = char
      escaped = false
    elseif char == "\\" then
      local next_char = field_path:sub(index + 1, index + 1)
      if next_char == "." or next_char == "\\" then
        escaped = true
      else
        current[#current + 1] = char
      end
    elseif char == "." then
      segments[#segments + 1] = table.concat(current)
      current = {}
    else
      current[#current + 1] = char
    end
  end

  segments[#segments + 1] = table.concat(current)
  for _, segment in ipairs(segments) do
    if segment == "" then
      error("Invalid empty field path segment: " .. field_path)
    end
  end

  return segments
end

local function compare_as_text(left, right)
  return tostring(left) < tostring(right)
end

--- Pretty-print a Lua value as indented JSON text.
--- When indent is omitted the configured json_indent option is used.
function M.json_pretty(value, indent)
  indent = indent or require("arangodb.config").get().json_indent or 2
  local encode = vim.json.encode
  local number_text = json.number_text
  local parts = {}
  local size = 0
  local breaks = {}

  local function add(text)
    size = size + 1
    parts[size] = text
  end

  local function add_break(depth)
    local text = breaks[depth]
    if not text then
      text = "\n" .. string.rep(" ", depth * indent)
      breaks[depth] = text
    end
    add(text)
  end

  local function write(item, depth)
    if type(item) ~= "table" then
      add(item == vim.NIL and "null" or number_text(item) or encode(item))
      return
    end

    if M.is_list(item) then
      if #item == 0 then
        add("[]")
        return
      end
      add("[")
      for index = 1, #item do
        if index > 1 then
          add(",")
        end
        add_break(depth + 1)
        write(item[index], depth + 1)
      end
      add_break(depth)
      add("]")
      return
    end

    local keys = {}
    local only_strings = true
    for key in pairs(item) do
      keys[#keys + 1] = key
      only_strings = only_strings and type(key) == "string"
    end
    if #keys == 0 then
      add("{}")
      return
    end
    if only_strings then
      table.sort(keys)
    else
      table.sort(keys, compare_as_text)
    end
    add("{")
    for index, key in ipairs(keys) do
      if index > 1 then
        add(",")
      end
      add_break(depth + 1)
      add(encode(tostring(key)))
      add(": ")
      write(item[key], depth + 1)
    end
    add_break(depth)
    add("}")
  end

  write(value, 0)
  return table.concat(parts)
end

return M
