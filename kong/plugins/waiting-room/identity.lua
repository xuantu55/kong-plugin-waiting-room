-- Who the guest is. Only the `kong` that is passed in is used.
local jwt_parser = require "kong.plugins.jwt.jwt_parser"
local digest = require "resty.openssl.digest"
local to_hex = require("resty.string").to_hex

-- Above this a JSON number has lost digits, so two users could look the same.
local MAX_INTEGER = 2 ^ 53 - 1

-- Every part is told with its length, so no two lists of parts join to the same bytes.
local function join(...)
  local out = {}
  for i, part in ipairs({ ... }) do out[i] = #part .. ":" .. part end
  return table.concat(out)
end

-- The jwt plugin has checked the signature and left the token here. -> kind, value | nil
local function claim(name, kong)
  local raw = kong.ctx.shared.authenticated_jwt_token
  local jwt = type(raw) == "string" and jwt_parser:new(raw)
  local v = jwt and type(jwt.claims) == "table" and jwt.claims[name]
  if type(v) == "string" then return "s", v end
  if type(v) == "number" and v % 1 == 0 and math.abs(v) <= MAX_INTEGER then return "n", ("%d"):format(v) end
end

-- Only a header of exactly this name. kong.request.get_header also takes X_User_Id for X-User-Id, and Kong 3.5 even when a proxy or
-- a plugin has set the right one: a guest could be anybody, and as many guests as they like. Two values are nobody,
-- and so is a request with more headers than Kong reads (1000), where a second value may be among the rest.
local function header(name, kong)
  local headers, cut = kong.request.get_headers(1000)
  local v = rawget(headers, name:lower())
  return not cut and type(v) == "string" and v or nil
end

local _M = {}

-- -> bytes that name the guest | nil: nobody
function _M.get(conf, kong)
  local source, name = conf.identity.source, conf.identity.name
  local consumer, credential = kong.client.get_consumer(), kong.client.get_credential()
  local owner = consumer and consumer.id or ""
  local kind, value = "s", nil
  if source == "header" then
    value = header(name, kong)
  elseif credential then
    -- Without a credential Kong let the request through as its anonymous consumer: all of those would be one guest.
    if source == "consumer" then value = owner
    elseif source == "credential" then value = credential.id
    elseif source == "jwt_claim" then kind, value = claim(name, kong) end
  end
  if not value or value == "" then return nil end
  return join(source, owner, kind, value)
end

-- What tickets and passes carry instead of the identity. Another formula would drop every ticket at an upgrade.
function _M.sub(queue, bytes)
  return to_hex(digest.new("sha256"):final(join(queue) .. bytes)):sub(1, 32)
end

return _M
