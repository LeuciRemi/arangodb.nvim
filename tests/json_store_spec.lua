local h = require("tests.helpers")

local uv = vim.uv or vim.loop

local function temporary_path()
  local path = vim.fn.tempname() .. ".json"
  vim.fn.mkdir(vim.fs.dirname(path), "p")
  return path
end

local function create_lock(path)
  local lock = path .. ".lock"
  local fd = assert(uv.fs_open(lock, "wx", 384))
  uv.fs_close(fd)
  return lock
end

-- Inject one failing libuv operation only for the duration of a synthetic update.
local function failed_update(operation, fault, initial, expect_callback)
  local store = require("arangodb.json_store")
  local path = temporary_path()
  local lines = { initial or '[{"name":"kept"}]' }
  vim.fn.writefile(lines, path)
  local callback_ran = false
  local original = uv[operation]
  uv[operation] = function(...)
    return fault(original, ...)
  end
  local ok = pcall(store.update, path, function()
    callback_ran = true
    return { { name = "new" } }
  end)
  uv[operation] = original

  h.eq(lines, vim.fn.readfile(path))
  h.eq(false, ok)
  h.eq(expect_callback or false, callback_ran)
  h.eq({}, vim.fn.glob(path .. ".tmp.*", false, true))
  h.eq({}, vim.fn.glob(path .. ".corrupt-*", false, true))
  h.eq(0, vim.fn.filereadable(path .. ".lock"))
  vim.fn.delete(path)
end

local function io_error()
  return nil, "simulated I/O error", "EIO"
end

return {
  h.test("updates see entries written by another writer in between", function()
    local store = require("arangodb.json_store")
    local path = temporary_path()
    local seen = {}

    local function append(name)
      return store.update(path, function(entries)
        seen[#seen + 1] = vim.deepcopy(entries)
        local updated = vim.deepcopy(entries)
        updated[#updated + 1] = { name = name }
        return updated
      end)
    end

    append("first")
    append("second")
    local entries = append("third")

    h.eq({ { name = "first" }, { name = "second" } }, seen[3])
    h.eq(3, #entries)
    h.eq({ { name = "first" }, { name = "second" }, { name = "third" } }, store.read(path))
    vim.fn.delete(path)
  end),

  h.test("a held lock fails the update without touching the data file", function()
    local store = require("arangodb.json_store")
    local path = temporary_path()
    vim.fn.writefile({ '[{"name":"kept"}]' }, path)
    local lock = create_lock(path)

    local started = uv.now()
    h.fails("is locked by another Neovim instance", function()
      store.update(path, function()
        return { { name = "lost" } }
      end, { label = "AQL library", lock_timeout = 50 })
    end)

    h.eq(true, uv.now() - started >= 50)
    h.eq({ { name = "kept" } }, store.read(path))
    h.eq(1, vim.fn.filereadable(lock))
    vim.fn.delete(lock)
    vim.fn.delete(path)
  end),

  h.test("a lock file older than ten seconds is taken over", function()
    local store = require("arangodb.json_store")
    local path = temporary_path()
    local lock = create_lock(path)
    assert(uv.fs_utime(lock, os.time() - 20, os.time() - 20))

    local entries = store.update(path, function()
      return { { name = "taken over" } }
    end, { lock_timeout = 50 })

    h.eq({ { name = "taken over" } }, entries)
    h.eq(0, vim.fn.filereadable(lock))
    h.eq({ { name = "taken over" } }, store.read(path))
    vim.fn.delete(path)
  end),

  h.test("the lock file is released when the update fails", function()
    local store = require("arangodb.json_store")
    local path = temporary_path()
    vim.fn.writefile({ '[{"name":"kept"}]' }, path)

    h.fails("boom", function()
      store.update(path, function()
        error("boom")
      end)
    end)

    h.eq(0, vim.fn.filereadable(path .. ".lock"))
    h.eq({ { name = "kept" } }, store.read(path))
    vim.fn.delete(path)
  end),

  h.test("failure to reclaim a stale lock does not spin", function()
    local store = require("arangodb.json_store")
    local path = temporary_path()
    local lock = create_lock(path)
    assert(uv.fs_utime(lock, os.time() - 20, os.time() - 20))
    local unlink = uv.fs_unlink
    local attempts = 0
    uv.fs_unlink = function(name)
      attempts = attempts + 1
      -- Fail only once so an implementation which retries cannot hang the suite.
      if attempts == 1 then
        return nil, "access denied", "EACCES"
      end
      return unlink(name)
    end
    local ok = pcall(store.update, path, function()
      return {}
    end)
    uv.fs_unlink = unlink
    h.eq(1, attempts)
    h.eq(false, ok)
    h.eq(1, vim.fn.filereadable(lock))
    h.eq(0, vim.fn.filereadable(path))
    vim.fn.delete(lock)
  end),

  h.test("access denied is not treated as a missing store", function()
    failed_update("fs_open", function(original, path, mode, permissions)
      if mode == "r" then
        return nil, "access denied", "EACCES"
      end
      return original(path, mode, permissions)
    end)
  end),

  h.test("failed stat preserves the original store", function()
    failed_update("fs_fstat", io_error)
  end),

  h.test("failed read preserves the original store", function()
    failed_update("fs_read", io_error)
  end),

  h.test("short read is not handled as corrupt JSON", function()
    failed_update("fs_read", function(original, fd, _, offset)
      return original(fd, 2, offset)
    end)
  end),

  h.test("short write never publishes truncated JSON", function()
    failed_update("fs_write", function(original, fd, body, offset)
      return original(fd, body:sub(1, 2), offset)
    end, nil, true)
  end),

  h.test("a failed sync prevents publication", function()
    failed_update("fs_fsync", io_error, nil, true)
  end),

  h.test("a failed close prevents publication", function()
    local store = require("arangodb.json_store")
    local path = temporary_path()
    vim.fn.writefile({ "[]" }, path)
    local close, writing = uv.fs_close, false
    uv.fs_close = function(fd)
      local result = close(fd)
      if writing then
        return io_error()
      end
      return result
    end
    local ok = pcall(store.update, path, function()
      writing = true
      return { { name = "new" } }
    end)
    uv.fs_close = close
    h.eq(false, ok)
    h.eq({ "[]" }, vim.fn.readfile(path))
    h.eq({}, vim.fn.glob(path .. ".tmp.*", false, true))
    h.eq(0, vim.fn.filereadable(path .. ".lock"))
    vim.fn.delete(path)
  end),

  h.test("a failed final rename cleans up the temporary file", function()
    failed_update("fs_rename", io_error, nil, true)
  end),

  h.test("a failed backup preserves the corrupt source", function()
    failed_update("fs_rename", function(original, from, to)
      if to:find(".corrupt-", 1, true) then
        return io_error()
      end
      return original(from, to)
    end, "{bad json")
  end),

  h.test("a backup from the same second is never overwritten", function()
    local store = require("arangodb.json_store")
    local path = temporary_path()
    local now = os.time()
    local backup = path .. ".corrupt-" .. now
    vim.fn.writefile({ "old backup" }, backup)
    vim.fn.writefile({ "{bad json" }, path)
    local real_time = os.time
    os.time = function()
      return now
    end
    local ok = pcall(store.update, path, function()
      return {}
    end)
    os.time = real_time
    h.eq({ "old backup" }, vim.fn.readfile(backup))
    h.eq({ "{bad json" }, vim.fn.readfile(path))
    h.eq(false, ok)
    h.eq(0, vim.fn.filereadable(path .. ".lock"))
    vim.fn.delete(backup)
    vim.fn.delete(path)
  end),

  h.test("a JSON encoding failure leaves no temporary file or lock", function()
    local store = require("arangodb.json_store")
    local path = temporary_path()
    local ok = pcall(store.update, path, function()
      return { function() end }
    end)
    h.eq(false, ok)
    h.eq({}, vim.fn.glob(path .. ".tmp.*", false, true))
    h.eq(0, vim.fn.filereadable(path .. ".lock"))
    h.eq(0, vim.fn.filereadable(path))
  end),

  h.test("temporary files are private and never reuse an existing name", function()
    local store = require("arangodb.json_store")
    local path = temporary_path()
    local existing = path .. ".tmp." .. vim.fn.getpid()
    vim.fn.writefile({ "unrelated" }, existing)
    store.update(path, function()
      return { { name = "stored" } }
    end)
    h.eq({ "unrelated" }, vim.fn.readfile(existing))
    h.eq("rw-------", vim.fn.getfperm(path))
    h.eq({ { name = "stored" } }, store.read(path))
    vim.fn.delete(existing)
    vim.fn.delete(path)
  end),
}
