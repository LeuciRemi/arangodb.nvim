local h = require("tests.helpers")

local envelope = {
  database = "test",
  mode = "execute",
  page = 1,
  count = 2,
  hasMore = false,
  result = {
    { name = "Alice", score = 10 },
    { name = "Bob, Jr.", score = 9 },
  },
}

return {
  h.test("AQL results render as tables and encode CSV safely", function()
    local result = require("arangodb.aql_result")
    local markdown = result.table_text(envelope)
    h.matches("| name | score |", markdown)
    h.matches("| Alice | 10 |", markdown)
    local csv = result.csv_text(envelope)
    h.matches("name,score", csv)
    h.matches('"Bob, Jr%."', csv)
  end),

  h.test("structured AQL responses remain visible with table format selected", function()
    local result = require("arangodb.aql_result")
    for mode, response in pairs({
      explain = { plan = { nodes = { { type = "ReturnNode" } } } },
      validate = { parsed = true, bindVars = { "value" } },
    }) do
      local structured = { database = "test", mode = mode, response = response }
      local text, filetype = result.render(structured, "table")
      h.eq("json", filetype)
      h.eq(structured, vim.json.decode(text))
    end
    local _, filetype = result.render(envelope, "table")
    h.eq("markdown", filetype)
  end),

  h.test("AQL result exports support JSON CSV and Markdown", function()
    local result = require("arangodb.aql_result")
    for _, extension in ipairs({ "json", "csv", "md" }) do
      local path = vim.fn.tempname() .. "." .. extension
      h.eq(path, result.export(envelope, path))
      h.eq(1, vim.fn.filereadable(path))
      h.eq(true, #vim.fn.readfile(path, "b") > 0)
      vim.fn.delete(path)
    end
  end),

  h.test("AQL exports refuse silent overwrite and unsupported paths", function()
    local result = require("arangodb.aql_result")
    local path = vim.fn.tempname() .. ".json"
    vim.fn.writefile({ "original" }, path)
    h.fails("already exists", function()
      result.export(envelope, path)
    end)
    h.eq("original", vim.fn.readfile(path)[1])
    h.eq(path, result.export(envelope, path, { overwrite = true }))
    h.matches("Alice", table.concat(vim.fn.readfile(path), "\n"))
    h.fails("Unsupported AQL export extension", function()
      result.export(envelope, vim.fn.tempname() .. ".xml")
    end)

    local parent = vim.fn.tempname()
    vim.fn.writefile({ "not a directory" }, parent)
    h.fails("Unable to create AQL export directory", function()
      result.export(envelope, parent .. "/result.json")
    end)
    vim.fn.delete(path)
    vim.fn.delete(parent)
  end),

  h.test("an incomplete export write keeps the previous file", function()
    local result = require("arangodb.aql_result")
    local uv = vim.uv or vim.loop
    local directory = vim.fn.tempname()
    vim.fn.mkdir(directory)
    local path = directory .. "/export.csv"
    vim.fn.writefile({ "original" }, path)
    local original = uv.fs_write
    uv.fs_write = function(fd, content, offset)
      return original(fd, content:sub(1, 4), offset)
    end
    local ok, err = pcall(result.export, envelope, path, { overwrite = true })
    uv.fs_write = original
    h.eq(false, ok)
    h.matches("incomplete write", tostring(err))
    h.eq({ "original" }, vim.fn.readfile(path))
    h.eq(1, #vim.fn.readdir(directory))
    vim.fn.delete(directory, "rf")
  end),

  h.test("table headers escape Markdown separators and line breaks", function()
    local markdown = require("arangodb.aql_result").table_text({ result = { { ["a|b\nc"] = 1 } } })
    h.eq("| a\\|b\\nc |", vim.split(markdown, "\n")[2])
  end),

  h.test("exports keep the exact text of large and decimal numbers", function()
    local rows = require("arangodb.json").decode(
      '[{"n":9007199254740993,"f":0.07,"list":[0.07],"imei":490154203237518,"lat":48.12345678901234}]'
    )
    local csv = require("arangodb.aql_result").csv_text({ result = rows })
    h.eq("f,imei,lat,list,n\r\n0.07,490154203237518,48.12345678901234,[0.07],9007199254740993\r\n", csv)
  end),

  h.test("mixed tabular AQL values preserve complete rows", function()
    local result = require("arangodb.aql_result")
    local mixed = { result = { 1, { name = "Alice" }, { "nested", 2 }, vim.NIL } }
    local markdown = result.table_text(mixed)
    h.matches("| value |", markdown)
    h.matches("| 1 |", markdown)
    h.matches("name.*Alice", markdown)
    h.matches("nested", markdown)
    h.matches("null", markdown)
  end),
}
