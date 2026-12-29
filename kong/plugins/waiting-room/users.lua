-- Per-user tickets and take-number marks in shared dict; each step is one atomic dict op (no lock).
local ffi = require "ffi"
local b64 = require "ngx.base64"
local enc = ffi.new("double[1]")
-- A dict gives out pieces of 128 or 256 bytes, header included. The names are binary and the
-- prefixes one letter, so that each of the two keys of a user fits in 128.
local PTR, HOLD, MARK = "n", "h", "m"
local MARK_TTL = 4
local PTR_TTL = 86400 -- max ticket_ttl: pointer may outlive the berth so renew+expire cannot shorten a newer save

local function pack_n(n)
  enc[0] = n
  return ffi.string(enc, 8)
end

local function unpack_n(s)
  ffi.copy(enc, s, 8)
  return tonumber(enc[0])
end

local function raw(hex)
  return (hex:gsub("%x%x", function(c) return string.char(tonumber(c, 16)) end))
end

local function ptr_key(q, sub) return PTR .. raw(q.id) .. raw(sub) end

local function hold_key(q, sub, g, n)
  return HOLD .. raw(q.id) .. raw(sub) .. b64.decode_base64url(g) .. pack_n(n)
end

local function mark_key(q, sub) return MARK .. raw(q.id) .. raw(sub) end

local function ttl(q, t) return t.ttl or q.ticket_ttl end

local users = {}
users.__index = users

function users.new(opts)
  return setmetatable({ dict = opts.dict }, users)
end

function users:find(q, sub)
  local at = self.dict:get(ptr_key(q, sub))
  if not at then return nil end
  local g, n = at:sub(1, 22), unpack_n(at:sub(23, 30))
  local hold = self.dict:get(hold_key(q, sub, g, n))
  if not hold then return nil end
  local nb = unpack_n(hold)
  if nb == 0 then return { g = g, n = n } end
  return { g = g, n = n, nb = nb }
end

function users:save(q, sub, t)
  local life, hv = ttl(q, t), pack_n(t.nb or 0)
  local hk = hold_key(q, sub, t.g, t.n)
  if not self.dict:safe_add(hk, hv, life) then return false end
  local pk, pv = ptr_key(q, sub), t.g .. pack_n(t.n)
  if self.dict:safe_add(pk, pv, life) or self.dict:replace(pk, pv, life) then return true end
  self.dict:delete(hk)
  return false
end

function users:renew(q, sub, t)
  local at = self.dict:get(ptr_key(q, sub))
  if not at then return false end
  local g, n = at:sub(1, 22), unpack_n(at:sub(23, 30))
  if g ~= t.g or n ~= t.n then return false end
  local hk, life = hold_key(q, sub, g, n), ttl(q, t)
  if not self.dict:replace(hk, pack_n(t.nb or 0), life) then return false end
  self.dict:expire(ptr_key(q, sub), PTR_TTL)
  return true
end

function users:mark(q, sub, id)
  local ok, err = self.dict:safe_add(mark_key(q, sub), id, MARK_TTL)
  return ok or err ~= "exists" -- a full dict must not refuse anybody
end

function users:unmark(q, sub, id)
  local k = mark_key(q, sub)
  if self.dict:get(k) == id then self.dict:delete(k) end
end

return users
