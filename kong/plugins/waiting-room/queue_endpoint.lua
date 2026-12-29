-- POST takes a number, GET asks for the turn.
-- Dict, Redis and the clock reach this module only through the objects passed in.
local identity = require "kong.plugins.waiting-room.identity"
local token = require "kong.plugins.waiting-room.token"
local decide = require "kong.plugins.waiting-room.decide"
local response = require "kong.plugins.waiting-room.response"

local M = {}
M.__index = M
local TICKET = "X-Waiting-Room-Ticket"

-- keep: with enforce off this error stays an error and counts nothing (no one to sign for, or we cannot sign).
local function fail(reason, after, keep) return { status = "error", reason = reason, after = after, keep = keep } end

-- One object serves every plugin of the node: only the functions and stores passed in are kept, never a request or a config.
function M.new(o)
  return setmetatable({ state = o.state, users = o.users, batch = o.batch, metrics = o.metrics,
    now = o.now or ngx.now, random = o.random or math.random, new_id = o.new_id }, M)
end

function M:pass(conf, sub, from, now)
  local jwt, exp = token.sign_pass(conf.signing_keys, { q = conf.queue, sub = sub, dry = not conf.enforce or nil }, from, conf.pass_ttl)
  if not jwt then return fail("unavailable", nil, true) end
  return { status = "admitted", pass = jwt, expires_in = exp - math.floor(now) }
end

-- r: result of decide.run for the ticket t. always: sign a ticket even when the guest holds a good one.
function M:answer(conf, q, sub, now, r, t, held_exp, always)
  if r.status == "admitted" then return self:pass(conf, sub, r.from, now) end
  if r.status ~= "waiting" then return fail(r.status == "unknown" and "unavailable" or "ticket_expired", r.after) end
  -- A ticket carries whole milliseconds. The dict gets the same number, or POST and GET would disagree at the end of the slot.
  local late, nb, jwt, exp = r.nb and not t.nb, r.nb and token.appointment(r.nb)
  if always or late or (held_exp and held_exp - now < q.ticket_ttl / 2) then
    jwt, exp = token.sign_ticket(conf.signing_keys, { q = conf.queue, sub = sub, g = t.g, n = t.n, nb = nb }, now, q.ticket_ttl)
    if not jwt then return fail("unavailable", nil, true) end
  end
  -- The dict must outlive every ticket of the guest: another node may have signed one that ends later.
  -- A ticket signed now replaces the one held, so only the held one counts when none is signed.
  local life = math.max(q.ticket_ttl, (exp or held_exp or 0) - now)
  self.users:renew(q, sub, { g = t.g, n = t.n, nb = nb, ttl = life })
  return { status = "waiting", position = r.position, eta = r.eta, after = r.after, nb = nb, ticket = jwt, late = late }
end

function M:post(conf, q, sub, now)
  local users = self.users
  -- The numbers of the queue are always read after the ticket: another worker may store a ticket of a new life between the two.
  local held = users:find(q, sub)
  local view = self.state:get(q)
  local r = held and decide.run(view, held, q, now, self.random)
  if r and r.status ~= "expired" then return self:answer(conf, q, sub, now, r, held, nil, true) end
  if not view.can_take then return fail("unavailable") end
  local id = self.new_id()
  if not users:mark(q, sub, id) then
    local r = fail("unavailable", 1)
    r.counted = "busy"          -- the guest asked twice at once: not to be taken for a failure in the metrics
    return r
  end
  -- The request before may have stored its ticket just now.
  held = users:find(q, sub)
  view, now = self.state:get(q), self.now()
  if held then
    r = decide.run(view, held, q, now, self.random)
    if r.status ~= "expired" then
      users:unmark(q, sub, id)
      return self:answer(conf, q, sub, now, r, held, nil, true)
    end
  end
  if not view.can_take then
    users:unmark(q, sub, id)
    return fail("unavailable")
  end
  -- The batch removes the mark itself, whatever it answers.
  local got, why = self.batch:take(q, { sub = sub, id = id })
  if not got then return fail(why) end
  -- The batch may have waited for seconds: clock and numbers are read again.
  now = self.now()
  r = decide.run(self.state:get(q), got, q, now, self.random)
  return self:answer(conf, q, sub, now, r, got, nil, true)
end

-- -> r, sub
function M:route(conf, q, kong)
  local method = kong.request.get_method()
  if method ~= "POST" and method ~= "GET" then return fail("method_not_allowed", nil, true) end
  local bytes = identity.get(conf, kong)
  if not bytes then return fail("identity_missing", nil, true) end
  local sub, now, ticket = identity.sub(conf.queue, bytes), self.now()
  if method == "GET" then
    local why
    ticket, why = token.check(conf.signing_keys, kong.request.get_header(TICKET), "wr-ticket", conf.queue, sub, now)
    if not ticket then return fail(why == "expired" and "ticket_expired" or "ticket_invalid"), sub end
  end
  if not (q and self.state and self.users and self.batch) then return fail("unavailable"), sub end
  if not ticket then return self:post(conf, q, sub, now), sub end
  local r = decide.run(self.state:get(q), ticket, q, now, self.random)
  return self:answer(conf, q, sub, now, r, ticket, ticket.exp), sub
end

function M:handle(conf, q, kong)
  local r, sub = self:route(conf, q, kong)
  if not conf.enforce and not r.keep and r.status ~= "admitted" then
    local now = self.now()
    r = self:pass(conf, sub, now, now)
    r.would_wait = r.status == "admitted"
  end
  local function count(name, reason, role) self.metrics:count(conf.queue, name, 1, reason, role) end
  if r.status == "admitted" then
    count("admitted_total")
    if r.would_wait then count("would_wait_total") end
  elseif conf.enforce then
    if r.status == "error" then
      count("rejected_total", r.counted or r.reason, "queue_endpoint")
      if r.reason == "ticket_expired" then count("expired_total") end
    elseif r.late then
      count("late_total")
    end
  end
  return response.build(r, self.random)
end

return M
