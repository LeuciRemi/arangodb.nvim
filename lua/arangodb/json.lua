--- JSON codec that keeps the source text of numbers a Lua double would alter.
---
--- `vim.json` decodes numbers to doubles and encodes them with 14 to 16
--- significant digits, so 0.07 or 9007199254740993 change on a round trip.
--- Those literals are decoded to tagged strings instead; `encode`, `text`, and
--- `utils.json_pretty` turn them back into their exact source text.
local M = {}

-- The control character keeps the tag out of any realistic document value.
local TAG = "\1arangodb.number:"
local TAG_BYTE = TAG:byte(1)
local ENCODED_TAG = "\\u0001arangodb.number:"
local ENCODED_PATTERN = '"' .. vim.pesc(ENCODED_TAG) .. '([%d%.eE+-]+)"'

local function tag_inexact(text)
  local number = tonumber(text)
  -- The encoder rejects infinities, and recent decoders read -0 as the integer 0,
  -- which the comparison cannot see.
  if text == "-0" or math.abs(number) == math.huge or vim.json.encode(number) ~= text then
    return '"' .. ENCODED_TAG .. text .. '"'
  end
end

local rewriter
do
  local lpeg = vim.lpeg
  local P, R, S = lpeg.P, lpeg.R, lpeg.S
  local digit = R("09")
  local sign = P("-") ^ -1
  -- Every supported Neovim encodes fourteen digits exactly, so short integers
  -- skip the check.
  local short_integer = (P("-") * R("19") + digit) * digit ^ -13 * -(digit + S(".eE"))
  local integer = P("0") + R("19") * digit ^ 0
  -- A number in key position is invalid JSON and must stay invalid.
  local not_key = -(S(" \t\r\n") ^ 0 * P(":"))
  local number = sign * integer * (P(".") * digit ^ 1) ^ -1 * (S("eE") * S("+-") ^ -1 * digit ^ 1) ^ -1
  local str = P('"') * ((1 - S('"\\')) ^ 1 + P("\\") * 1) ^ 0 * P('"')
  local other = (1 - (S('"-') + digit)) ^ 1
  rewriter = lpeg.Cs((other + str + short_integer + number * not_key / tag_inexact + 1) ^ 0)
end

--- Return the exact source text of a tagged number, or nil for any other value.
function M.number_text(value)
  if type(value) == "string" and value:byte(1) == TAG_BYTE and value:sub(1, #TAG) == TAG then
    return value:sub(#TAG + 1)
  end
end

--- Return the display text of a decoded scalar.
function M.text(value)
  -- `tostring` rounds numbers to fourteen digits, unlike the JSON encoder.
  if type(value) == "number" then
    return vim.json.encode(value)
  end
  return M.number_text(value) or tostring(value)
end

--- Decode JSON text, raising like `vim.json.decode` when it is invalid.
function M.decode(text)
  return vim.json.decode(rewriter:match(text))
end

--- Encode a value, restoring the exact text of numbers decoded by this module.
function M.encode(value)
  local encoded = vim.json.encode(value)
  if encoded:find(ENCODED_TAG, 1, true) then
    encoded = encoded:gsub(ENCODED_PATTERN, "%1")
  end
  return encoded
end

return M
