--- Shared JSON list storage with atomic writes and cross-instance locking.
--- Every read-modify-write goes through `update` so that two Neovim instances
--- writing the same file cannot silently lose each other's entries.
local M = {}

local json = require("arangodb.json")
local uv = vim.uv or vim.loop

local DEFAULT_LOCK_TIMEOUT = 1000
local STALE_LOCK_SECONDS = 10
local LOCK_RETRY_MS = 10
local LOCKED_SUFFIX = " is locked by another Neovim instance"

local function with_fd(fd, fn)
  local ok, value = pcall(fn, fd)
  local closed, close_err = uv.fs_close(fd)
  if not ok then
    error(value, 0)
  end
  assert(closed, close_err)
  return value
end

local function read_file(path)
  local fd, err, code = uv.fs_open(path, "r", 384)
  if code == "ENOENT" then
    return ""
  end
  assert(fd, err)
  return with_fd(fd, function(handle)
    local stat = assert(uv.fs_fstat(handle))
    local content = assert(uv.fs_read(handle, stat.size, 0))
    assert(#content == stat.size, "Incomplete AQL store read")
    return content
  end)
end

--- Missing and empty files are healthy. The second result flags unusable data,
--- and the third distinguishes I/O failures from content that can be backed up.
function M.read(path)
  local readable, content = pcall(read_file, path)
  if not readable then
    return {}, true, content
  end
  if content == "" then
    return {}
  end
  local ok, decoded = pcall(json.decode, content)
  if not ok or type(decoded) ~= "table" or not require("arangodb.utils").is_list(decoded) then
    return {}, true
  end
  return decoded
end

--- Whether `err` reports a lock timeout raised by `update`.
function M.locked(err)
  local message = type(err) == "string" and err or ""
  return message:sub(-#LOCKED_SUFFIX) == LOCKED_SUFFIX
end

local function back_up_corrupt(path, label, title)
  local backup = string.format("%s.corrupt-%d", path, os.time())
  -- Reserve the name exclusively so two corruptions in one second cannot
  -- replace a previous backup. Abort if the original cannot be preserved.
  local fd = assert(uv.fs_open(backup, "wx", 384))
  local ok, err = pcall(function()
    assert(uv.fs_close(fd))
    assert(uv.fs_rename(path, backup))
  end)
  if not ok then
    pcall(uv.fs_unlink, backup)
    error(err, 0)
  end
  vim.notify("Invalid " .. label .. " file backed up to " .. backup, vim.log.levels.WARN, { title = title })
end

local function write_entries(path, entries, label)
  local encoded = json.encode(entries)
  local fd, temporary = uv.fs_mkstemp(path .. ".tmp.XXXXXX")
  assert(fd, temporary)
  local ok, err = pcall(function()
    with_fd(fd, function(handle)
      local written = assert(uv.fs_write(handle, encoded, 0))
      assert(written == #encoded, "Incomplete write to " .. label .. " file")
      assert(uv.fs_fsync(handle))
    end)
    assert(uv.fs_rename(temporary, path))
  end)
  if not ok then
    pcall(uv.fs_unlink, temporary)
    error(err, 0)
  end
end

local function is_stale(stat)
  return os.time() - stat.mtime.sec > STALE_LOCK_SECONDS
end

--- Take the exclusive lock, waiting and taking over stale locks until `timeout` ms.
local function acquire(path, timeout, label)
  local lock = path .. ".lock"
  vim.fn.mkdir(vim.fs.dirname(path), "p")
  local deadline = uv.now() + timeout
  while true do
    local fd, _, code = uv.fs_open(lock, "wx", 384)
    if fd then
      uv.fs_close(fd)
      return lock
    end
    if code ~= "EEXIST" then
      error(string.format("Unable to lock %s: %s", lock, tostring(code or fd)), 0)
    end
    local stat = uv.fs_stat(lock)
    if stat and is_stale(stat) then
      -- Another writer may already have reclaimed it. Other errors must not
      -- spin forever on the same stale lock.
      local removed, err, remove_code = uv.fs_unlink(lock)
      if not removed and remove_code ~= "ENOENT" then
        error(err or "Unable to reclaim stale lock", 0)
      end
    else
      if uv.now() >= deadline then
        error(label .. LOCKED_SUFFIX, 0)
      end
      vim.wait(LOCK_RETRY_MS)
    end
  end
end

--- Read, transform, and atomically rewrite the stored list under an exclusive lock.
--- `fn` receives the stored list and returns the new list, or `nil` to leave the
--- file untouched. A corrupt file is backed up before `fn` runs.
function M.update(path, fn, opts)
  opts = opts or {}
  local label = opts.label or "AQL store"
  local title = opts.title or ("ArangoDB " .. label)
  local lock = acquire(path, opts.lock_timeout or DEFAULT_LOCK_TIMEOUT, label)
  local ok, result = pcall(function()
    local entries, corrupt, read_err = M.read(path)
    if read_err then
      error(read_err, 0)
    end
    if corrupt then
      back_up_corrupt(path, label, title)
    end
    local updated = fn(entries)
    if updated ~= nil then
      write_entries(path, updated, label)
    end
    return updated
  end)
  pcall(uv.fs_unlink, lock)
  if not ok then
    error(result, 0)
  end
  return result
end

return M
