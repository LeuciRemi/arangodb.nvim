local h = require("tests.helpers")

return {
  h.test("setup rejects connection URLs that cannot be parsed", function()
    local config = require("arangodb.config")
    h.fails("prod", function()
      config.setup({ connections = { prod = "localhost:8529/mydb" } })
    end)
    h.fails("prod", function()
      config.setup({ connections = { prod = { url = "localhost:8529/mydb" } } })
    end)
    h.fails("prod", function()
      config.setup({ connections = { { name = "prod", url = "localhost:8529/mydb" } } })
    end)
    config.setup()
  end),

  h.test("tls_ca_file expands ~ for requests and the health check", function()
    local config = require("arangodb.config")
    local original_system, original_warn = vim.system, vim.health.warn
    local original_home, original_wildignore = vim.env.HOME, vim.o.wildignore
    local home = vim.fn.tempname()
    vim.fn.mkdir(home, "p")
    vim.fn.writefile({ "test CA" }, home .. "/ca.pem")

    local cacert
    local warnings = {}
    local ok, err = xpcall(function()
      vim.env.HOME = home
      vim.o.wildignore = "*.pem"
      config.setup({ tls_ca_file = "~/ca.pem" })

      vim.system = function(args, _, callback)
        for index, arg in ipairs(args) do
          if arg == "--cacert" then
            cacert = args[index + 1]
          end
        end
        vim.schedule(function()
          callback({ stdout = "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}", stderr = "", code = 0 })
        end)
        return { kill = function() end }
      end
      require("arangodb.client.transport").request(
        { scheme = "https", host = "localhost", port = 8529, database = "_system" },
        "GET",
        "/_api/version"
      )

      vim.health.warn = function(message)
        warnings[#warnings + 1] = message
      end
      package.loaded["arangodb.health"] = nil
      require("arangodb.health").check()
    end, debug.traceback)

    vim.system, vim.health.warn = original_system, original_warn
    vim.env.HOME, vim.o.wildignore = original_home, original_wildignore
    package.loaded["arangodb.health"] = nil
    config.setup()
    vim.fn.delete(home, "rf")
    if not ok then
      error(err, 0)
    end

    h.eq(home .. "/ca.pem", cacert)
    h.eq(false, vim.tbl_contains(warnings, "TLS CA file is not readable"))
  end),
}
