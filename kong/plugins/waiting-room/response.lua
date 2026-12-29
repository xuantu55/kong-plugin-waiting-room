-- The answers: result -> HTTP code, body, headers. Pure, no call to Kong.
local M = {}

-- reason -> code, message, shortest delay, width of its random part. The messages are part of contract.json.
local ERRORS = {
  identity_missing = { 401, "Sign in first.", 1, 0.5 },
  ticket_invalid = { 400, "The ticket is missing or not valid.", 1, 0.5 },
  ticket_expired = { 410, "The turn was missed. Take a new number.", 1, 0.5 },
  method_not_allowed = { 405, "Use POST to take a number and GET to ask for the turn.", 1, 0.5 },
  queue_full = { 503, "The queue is full.", 7, 1.5 },
  unavailable = { 503, "The queue cannot answer right now.", 1, 1 },
  pass_missing = { 403, "Take a number first.", 1, 0.5 },
  pass_expired = { 403, "The pass has ended.", 1, 0.5 },
  pass_invalid = { 403, "The pass is not valid.", 1, 0.5 },
}

local function tenths(x) return math.floor(x * 10 + 0.5) / 10 end

function M.build(r, random)
  local body = { schema_version = 1, source = "waiting-room", status = r.status }
  local headers = { ["Content-Type"] = "application/json", ["Cache-Control"] = "no-store" }
  local code, after = 200, nil
  if r.status == "admitted" then
    body.pass, body.pass_expires_in = r.pass, r.expires_in
    return code, body, headers
  elseif r.status == "waiting" then
    body.position, body.ticket = r.position, r.ticket
    body.eta_seconds = r.eta and math.ceil(r.eta) or ngx.null
    after = tenths(r.after)
    if r.nb then
      -- An appointment is never told too early, when the slot is still closed, nor as "now".
      after = math.max(1, math.ceil(r.after))
      body.eta_seconds = after
    end
  else
    local e = ERRORS[r.reason]
    code, body.reason, body.message = e[1], r.reason, e[2]
    after = r.after or tenths(e[3] + e[4] * random())
    if r.reason == "method_not_allowed" then headers.Allow = "GET, POST" end
  end
  body.retry = { after_seconds = after }
  headers["Retry-After"] = tostring(math.ceil(after))
  return code, body, headers
end

return M
