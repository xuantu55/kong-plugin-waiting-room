-- The way in to a protected API.
local T = require "t"
-- T11.5: this role works on a node without the shared dict and without Redis. In place before the module loads.
local touched = {}
for _, name in ipairs({ "state", "users", "batch", "sync", "redis", "script" }) do
  package.preload["kong.plugins.waiting-room." .. name] = function() error("pass_check loads " .. name) end
end
ngx.shared = setmetatable({}, { __index = function(_, name) touched[#touched + 1] = name end })
local token = require "kong.plugins.waiting-room.token"
local identity = require "kong.plugins.waiting-room.identity"
local pass_check = require "kong.plugins.waiting-room.pass_check"
local it, eq = T.it, T.eq
local NOW, PASS = 1700000000.25, "X-Waiting-Room-Pass"
local A, B = { id = "a", secret = ("a"):rep(32) }, { id = "b", secret = ("b"):rep(32) }
local G = ("A"):rep(22)

local function conf(o)
  local c = { role = "pass_check", queue = "loan", identity = { source = "consumer" }, signing_keys = { A }, enforce = true, pass_ttl = 600 }
  for k, v in pairs(o or {}) do c[k] = v end; return c
end
local DRY = { enforce = false }
local function sub(who, queue)
  local someone = { client = { get_consumer = function() return { id = who or "guest-u1" } end, get_credential = function() return { id = "k" } end } }
  return identity.sub(queue or "loan", identity.get(conf(), someone))
end
local function pass(o)
  o = o or {}
  return (assert(token.sign_pass({ o.key or A }, { q = o.queue or "loan", sub = o.sub or sub(), dry = o.dry }, o.from or NOW, 600)))
end

-- Only what the module may use of Kong; anything else is an error.
local function only(name, t) return setmetatable(t, { __index = function(_, k) error(name .. "." .. tostring(k) .. " may not be used", 2) end }) end
-- One object serves every plugin of the node, so it is made once here too: nothing of a request or a config may stay in it.
local now, breaks, count
local function may_break(name) if breaks and breaks[name] then error("boom in " .. name .. " " .. tostring(breaks[name])) end end
local P = pass_check.new({ random = function() return 0.5 end, now = function() may_break("now"); return now end,
  metrics = only("metrics", { count = function(_, ...) may_break("count"); count(...); return true end }) })
-- o: conf, pass, more = { [another header] = value }, who (false: nobody), now, breaks = { [name of a call] = true }
-- -> what handle gave { code, body, headers }, and r = { counts, logs, headers, cleared, ok, err }
local function ask(o)
  local r = { counts = {}, logs = {}, headers = { [PASS:lower()] = o.pass, ["x-other"] = "stays" }, cleared = {} }
  for name, value in pairs(o.more or {}) do r.headers[name] = value end
  now, breaks = o.now or NOW, o.breaks
  local function log(...) for _, v in ipairs({ ... }) do r.logs[#r.logs + 1] = tostring(v) end; r.logged = true end
  local kong = only("kong", {
    client = only("kong.client", {
      get_consumer = function()
        r.first = r.first or r.cleared[1] or "nothing cleared"; may_break("get_consumer")
        if o.who ~= false then return { id = o.who or "guest-u1" } end
      end,
      get_credential = function() if o.who ~= false then return { id = "k" } end end,
    }),
    request = only("kong.request", {
      -- As in Kong: "_" in the name that came is as good as "-".
      get_header = function(name)
        may_break("get_header")
        if r.headers[name:lower()] then return r.headers[name:lower()] end
        for k, v in pairs(r.headers) do if k:gsub("_", "-") == name:lower() then return v end end
      end,
      get_method = function() return "GET" end,
    }),
    ctx = only("kong.ctx", { shared = {} }),
    service = only("kong.service", { request = only("kong.service.request", {
      -- As in Kong: what is cleared here can no longer be read from the request.
      clear_header = function(name) may_break("clear_header"); r.cleared[#r.cleared + 1] = name:lower(); r.headers[name:lower()] = nil end,
    }) }),
    log = setmetatable({}, { __index = function() return log end, __call = function(_, ...) log(...) end }),
  })
  count = function(queue, name, by, reason, role)
    eq(queue, (o.conf or {}).queue or "loan", "label queue")
    eq(role, name == "rejected_total" and "pass_check" or nil, "label role")
    local key = name .. (reason and "{" .. reason .. "}" or ""); r.counts[key] = (r.counts[key] or 0) + (by or 1)
  end
  local got = { pcall(P.handle, P, conf(o.conf), kong) }
  r.ok, r.err = got[1], not got[1] and got[2] or nil
  -- True of every request in this file, whatever comes out.
  if not (breaks and breaks.clear_header) then
    eq(r.first or PASS:lower(), PASS:lower(), "cleared before anything else"); eq(r.headers, { ["x-other"] = "stays" }, "headers for the backend")
  end
  local text = table.concat(r.logs, " ")
  for _, private in ipairs({ A.secret, B.secret, sub(o.who or nil), sub(o.who or nil, (o.conf or {}).queue or "loan"), o.who or "guest-u1", o.pass ~= "" and o.pass or nil }) do assert(not text:find(private, 1, true), "something private in the log: " .. text) end
  return { got[2], got[3], got[4] }, r
end
local function passes(o, counts)
  local got, r = ask(o); eq(r.err, nil, "error"); eq(got, {}, "let through"); eq(r.counts, counts or { passed_total = 1 }, "counters"); return r
end
local function refused(o, code, reason)
  local got, r = ask(o); eq(r.err, nil, "error"); eq({ got[1], (got[2] or {}).reason }, { code, reason }, "answer")
  eq({ got[2].source, got[2].status, got[2].schema_version, got[2].retry }, { "waiting-room", "error", 1, { after_seconds = 1.3 } })
  eq({ got[3]["Retry-After"], got[3]["Cache-Control"] }, { "2", "no-store" })
  eq(r.counts, { ["rejected_total{" .. reason .. "}"] = 1 }, "counters")
end
-- Every pass that is not good enough, with its reason. A function, so that each case signs its own.
local function bad()
  local good = pass(); local head, body, sign = good:match("^(.-)%.(.-)%.(.-)$")
  return {
    ["no pass"] = { nil, "pass_missing" }, ["an empty header"] = { "", "pass_missing" },
    ["over"] = { pass({ from = NOW - 700 }), "pass_expired" },
    ["not a token"] = { "abc", "pass_invalid" },
    ["a changed signature"] = { head .. "." .. body .. "." .. (sign:sub(1, 1) == "A" and "B" or "A") .. sign:sub(2), "pass_invalid" },
    ["a key that is not in the list"] = { pass({ key = B }), "pass_invalid" },
    ["another secret under the same id"] = { pass({ key = { id = "a", secret = B.secret } }), "pass_invalid" },
    ["another user"] = { pass({ sub = sub("u2") }), "pass_invalid" },
    ["another queue"] = { pass({ queue = "card" }), "pass_invalid" },
    ["another queue, with its own sub"] = { pass({ queue = "card", sub = sub("guest-u1", "card") }), "pass_invalid" },
    ["a ticket"] = { (assert(token.sign_ticket({ A }, { q = "loan", sub = sub(), g = G, n = 1 }, NOW, 14400))), "pass_invalid" },
  }
end

it("T11.1 a good pass goes through, again and again", function()
  local p = pass(); for _ = 1, 3 do passes({ pass = p }) end
end)
it("T11.1 every bad pass: 403 with its own reason, counted once", function()
  for what, case in pairs(bad()) do
    local ok, err = pcall(refused, { pass = case[1] }, 403, case[2]); assert(ok, what .. ": " .. tostring(err))
  end
end)
it("T11.1 the end of a pass: 5 s more for the clocks, then over", function()
  local exp = 1700000600; passes({ pass = pass(), now = exp + 5 }); refused({ pass = pass(), now = exp + 5.001 }, 403, "pass_expired")
end)
it("T11.1 nobody: 401, with a pass and without one", function()
  refused({ who = false, pass = pass() }, 401, "identity_missing"); refused({ who = false }, 401, "identity_missing")
end)
it("T11.1 every key of the list is good, wherever it stands", function()
  for _, keys in ipairs({ { A, B }, { B, A } }) do
    passes({ pass = pass({ key = A }), conf = { signing_keys = keys } }); passes({ pass = pass({ key = B }), conf = { signing_keys = keys } })
  end
end)
it("T11.2 a dry pass: refused with enforce, good without", function()
  refused({ pass = pass({ dry = true }) }, 403, "pass_invalid"); passes({ pass = pass({ dry = true }), conf = DRY })
end)
it("T11.3 enforce off: every bad pass goes through, counted with the same reason and not as rejected", function()
  for what, case in pairs(bad()) do
    local ok, err = pcall(passes, { pass = case[1], conf = DRY }, { ["would_reject_total{" .. case[2] .. "}"] = 1 }); assert(ok, what .. ": " .. tostring(err))
  end
end)
it("T11.3 enforce off: a good pass counts as good, nobody is counted as identity_missing", function()
  passes({ pass = pass(), conf = DRY })
  passes({ who = false, pass = pass(), conf = DRY }, { ["would_reject_total{identity_missing}"] = 1 })
  passes({ who = false, conf = DRY }, { ["would_reject_total{identity_missing}"] = 1 })
end)
it("T11.3 enforce off and the code raises: goes through, one line in the log, reason error", function()
  for _, name in ipairs({ "get_consumer", "now" }) do
    local r = passes({ pass = pass(), conf = DRY, breaks = { [name] = true } }, { ["would_reject_total{error}"] = 1 })
    eq(r.logged, true, "logged, broken: " .. name)
  end
end)
it("T11.3 an error may quote the pass: its text is not logged", function()
  local secret = pass(); local r = passes({ pass = secret, conf = DRY, breaks = { now = secret } }, { ["would_reject_total{error}"] = 1 })
  eq(table.concat(r.logs):find(secret, 1, true), nil, "the pass in the log")
end)
it("T11.3 the header cannot be read or removed: enforce off lets the guest through, enforce on raises", function()
  for _, name in ipairs({ "get_header", "clear_header" }) do
    local broken = { [name] = true }
    local r = passes({ pass = pass(), conf = DRY, breaks = broken }, { ["would_reject_total{error}"] = 1 }); eq(r.logged, true, "logged")
    local _, e = ask({ pass = pass(), breaks = broken }); eq(e.ok, false, name); assert(tostring(e.err):find("boom in " .. name, 1, true)); eq(e.counts, {}, "counters")
  end
end)
it("T11.1 two queues served by one object, in turns", function()
  local CARD = { queue = "card" }; local card, loan = pass({ queue = "card", sub = sub(nil, "card") }), pass()
  for _ = 1, 2 do
    passes({ pass = loan }); passes({ pass = card, conf = CARD })
    local got, r = ask({ pass = loan, conf = CARD }); eq(got[1], 403); eq(r.counts, { ["rejected_total{pass_invalid}"] = 1 })
  end
end)
it("T11.3 enforce off and the metrics raise: still goes through", function()
  local r = passes({ conf = DRY, breaks = { count = true } }, {}); eq(r.logged, true, "logged")
  passes({ pass = pass(), conf = DRY, breaks = { count = true, now = true } }, {})
end)
it("T11.3 the metrics raise: a good pass is good all the same, in both modes", function()
  for _, enforce in ipairs({ true, false }) do passes({ pass = pass(), conf = { enforce = enforce }, breaks = { count = true } }, {}) end
end)
it("T11.3 enforce on and the code raises: the error goes on to Kong, nobody gets in", function()
  for _, name in ipairs({ "get_consumer", "now" }) do
    local _, r = ask({ pass = pass(), breaks = { [name] = true } }); eq(r.ok, false, "raised, broken: " .. name)
    assert(tostring(r.err):find("boom in " .. name, 1, true), "the first error is kept: " .. tostring(r.err)); eq(r.counts, {}, "counters")
  end
end)
it("T50 a pass under a name with _ is a pass, and the backend does not see it either", function()
  -- ask() looks at the headers for the backend after every request.
  local p = pass()
  for _, name in ipairs({ "x_waiting-room-pass", "x-waiting_room-pass", "x-waiting-room_pass", "x_waiting_room-pass", "x_waiting-room_pass", "x-waiting_room_pass", "x_waiting_room_pass" }) do
    passes({ more = { [name] = p } }); passes({ pass = p, more = { [name] = p } }); refused({ more = { [name] = "abc" } }, 403, "pass_invalid")
    passes({ more = { [name] = "abc" }, conf = DRY }, { ["would_reject_total{pass_invalid}"] = 1 })
    passes({ more = { [name] = p }, conf = DRY, breaks = { get_header = true } }, { ["would_reject_total{error}"] = 1 })
  end
end)
it("T11.4 the header is gone before anything can fail, in both modes", function()
  -- ask() looks at the header after every request. Here the very first step after it breaks.
  for _, enforce in ipairs({ true, false }) do
    local _, r = ask({ pass = pass(), conf = { enforce = enforce }, breaks = { get_consumer = true } }); eq(r.cleared[1], PASS:lower())
  end
end)
it("T11.5 no shared dict was looked at, and no module of the queue was loaded", function()
  passes({ pass = pass() }); refused({}, 403, "pass_missing")
  for _, name in ipairs(touched) do assert(not name:find("waiting_room", 1, true), "looked at the dict " .. name) end
end)
T.done()
