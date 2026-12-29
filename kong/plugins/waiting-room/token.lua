-- Signs and checks tickets and passes: JWT with HS256.
local cjson = require "cjson"
local decode64 = require("ngx.base64").decode_base64url
local jwt_lib = require "resty.jwt"

local LEEWAY = 5        -- the clocks of two nodes differ by at most this much
local AFTER_NB = 10     -- a guest may come this late to an appointment
local MIN_SECRET = 32   -- a vault without an answer gives "", and anybody can sign with that

-- The library keeps its settings on the module, where another plugin may have changed them for the whole worker.
-- We call it through an object that hides the settings and passes on the functions.
local SETTINGS = { alg_whitelist = true, payload_encoder = true, payload_decoder = true, trusted_certs_file = true, x5u_content_retriever = true }
local engine = setmetatable({}, { __index = function(_, k) if not SETTINGS[k] then return jwt_lib[k] end end })
-- An empty rule for the claims: without one the library checks `exp` itself, with the shared leeway.
local NO_RULES = {}

-- The place of a guest: a whole number from 1 with at most 14 digits, all that cjson writes.
local function place(n) return type(n) == "number" and n % 1 == 0 and n >= 1 and n < 1e14 end

-- The type of every claim besides q and sub. What is checked here is not checked again by the callers.
local TYPES = {
  ["wr-ticket"] = { iat = "number", exp = "number", g = "string", n = "place", nb = "number?" },
  ["wr-pass"] = { iat = "number", exp = "number", dry = "boolean?" },
}

local function complete(c, typ)
  for name, want in pairs(TYPES[typ]) do
    local got = want == "place" and place(c[name]) and want or type(c[name])
    if got ~= want and got .. "?" ~= want and not (got == "nil" and want:sub(-1) == "?") then return false end
  end
  return true
end

local function usable(key) return type(key.secret) == "string" and #key.secret >= MIN_SECRET end

local function object(part)
  local ok, t = pcall(cjson.decode, decode64(part))
  return ok and type(t) == "table" and t or nil
end

local function sign(keys, claims, exp)
  local key = keys[1]
  if not key or not usable(key) then return nil, "the first signing key cannot be used" end
  claims.exp = exp
  return engine:sign(key.secret, { header = { typ = "JWT", alg = "HS256", kid = key.id }, payload = claims }), exp
end

local _M = {}

-- An appointment as tickets carry it: the first whole millisecond that is not earlier. Not ceil(nb * 1000) / 1000: from 2038 on
-- the product of a whole millisecond can land above it, and the appointment would move with each new ticket.
function _M.appointment(nb)
  local ms = math.floor(nb * 1000 + 0.5)
  if ms / 1000 < nb then ms = ms + 1 end
  return ms / 1000
end

-- Times are whole seconds, `nb` whole milliseconds: cjson writes 14 digits, and what we return must be what is signed.
function _M.sign_ticket(keys, c, now, ttl)
  local iat = math.floor(now)
  local nb, exp = nil, iat + ttl
  if c.nb then
    nb = _M.appointment(c.nb)
    exp = math.max(exp, math.ceil(nb) + AFTER_NB)
  end
  return sign(keys, { typ = "wr-ticket", q = c.q, sub = c.sub, g = c.g, n = c.n, nb = nb, iat = iat }, exp)
end

function _M.sign_pass(keys, c, from, ttl)
  local iat = math.floor(from)
  return sign(keys, { typ = "wr-pass", q = c.q, sub = c.sub, dry = c.dry or nil, iat = iat }, iat + ttl)
end

-- -> claims | nil, "invalid" | "expired". The end is looked at last: "expired" is said only of a token that is ours.
function _M.check(keys, jwt, typ, q, sub, now)
  local head, body = tostring(jwt):match("^([^.]+)%.([^.]+)%.[^.]+$")
  local h = head and object(head)
  -- Before any call of the library: it would follow the algorithm that the header asks for.
  if not h or h.alg ~= "HS256" or h.enc ~= nil then return nil, "invalid" end
  local secret
  for _, key in ipairs(keys) do
    if key.id == h.kid and usable(key) then secret = key.secret end
  end
  if not secret or not engine:verify(secret, jwt, NO_RULES).verified then return nil, "invalid" end
  local c = object(body)
  if not c or c.typ ~= typ or c.q ~= q or c.sub ~= sub or not complete(c, typ) then return nil, "invalid" end
  if now > c.exp + LEEWAY then return nil, "expired" end
  return c
end

return _M
