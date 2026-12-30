-- The way in to a protected API. No dict, no Redis.
local identity = require "kong.plugins.waiting-room.identity"
local token = require "kong.plugins.waiting-room.token"
local response = require "kong.plugins.waiting-room.response"

local M = {}
M.__index = M
local PASS = "X-Waiting-Room-Pass"
-- nginx and Kong take "_" for "-" when a header is read, but not when it is cleared. So all 8 are cleared, without a look at what came.
local SPELLED = {}
for _, a in ipairs({ "-", "_" }) do
  for _, b in ipairs({ "-", "_" }) do
    for _, c in ipairs({ "-", "_" }) do SPELLED[#SPELLED + 1] = "X" .. a .. "Waiting" .. b .. "Room" .. c .. "Pass" end
  end
end
local REASON = { invalid = "pass_invalid", expired = "pass_expired" }

-- One object serves every plugin of the node: only the functions passed in are kept, never a request or a config.
function M.new(o)
  return setmetatable({ metrics = o.metrics, now = o.now or ngx.now, random = o.random or math.random }, M)
end

local function clear(kong)
  for _, name in ipairs(SPELLED) do kong.service.request.clear_header(name) end
end

-- -> nil (good pass) | reason of the refusal
function M:verdict(conf, kong, jwt)
  local bytes = identity.get(conf, kong)
  if not bytes then return "identity_missing" end
  if not jwt then return "pass_missing" end
  local claims, why = token.check(conf.signing_keys, jwt, "wr-pass", conf.queue, identity.sub(conf.queue, bytes), self.now())
  if not claims then return REASON[why] end
  -- A dry pass was signed with enforce off: it must not open the door once enforce is on.
  if claims.dry and conf.enforce then return "pass_invalid" end
end

function M:handle(conf, kong)
  -- The backend must never see the pass, and Kong cannot read it again once it is cleared: read, clear, then anything else.
  -- Each in a pcall of its own: a read that fails must not keep the header, and with enforce off nothing here blocks a guest.
  local read, jwt = pcall(kong.request.get_header, PASS)
  local cleared, why = pcall(clear, kong)
  local ok, code, body, headers = pcall(function()
    if not read then error(jwt, 0) elseif not cleared then error(why, 0) end
    if jwt == "" then jwt = nil end
    local reason = self:verdict(conf, kong, jwt)
    if not reason then
      pcall(self.metrics.count, self.metrics, conf.queue, "passed_total")       -- a good pass is good, counted or not
      return
    end
    if not conf.enforce then
      self.metrics:count(conf.queue, "would_reject_total", 1, reason)
      return          -- what count returns must never become the answer
    end
    self.metrics:count(conf.queue, "rejected_total", 1, reason, "pass_check")
    return response.build({ status = "error", reason = reason }, self.random)
  end)
  if ok then return code, body, headers end
  -- Enforcing, the error goes on to Kong as it is: a 500 without a source, so the app keeps the pass.
  if conf.enforce then error(code, 0) end
  -- No text of the error: it may carry a pass or a sub.
  pcall(kong.log.err, "waiting-room pass_check failed, request let through")
  pcall(self.metrics.count, self.metrics, conf.queue, "would_reject_total", 1, "error")
end

return M
