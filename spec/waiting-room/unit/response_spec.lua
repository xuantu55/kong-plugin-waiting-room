-- The answers. contract.json holds one sample of each; the fake server is checked against the same file.
local T = require "t"
local cjson = require "cjson"
local response = require "kong.plugins.waiting-room.response"
local it, eq = T.it, T.eq
local f = assert(io.open("/w/spec/waiting-room/contract.json")); local samples = cjson.decode(f:read("*a")); f:close()
local function at(v) return function() return v end end
local function after(reason, random, given)
  local _, body, headers = response.build({ status = "error", reason = reason, after = given }, at(random))
  return body.retry.after_seconds, headers["Retry-After"]
end
local LAST = 1 - 2 ^ -53 -- the largest value below 1
local SHORT = { "identity_missing", "ticket_invalid", "ticket_expired", "method_not_allowed", "pass_missing", "pass_expired", "pass_invalid" }

it("T8.2 T8.4 every sample of contract.json: code, body as JSON, headers", function()
  assert(#samples >= 15, "samples")
  for _, s in ipairs(samples) do
    local code, body, headers = response.build(s.result, at(s.random))
    eq(code, s.http, s.name .. ": code")
    -- Through JSON, because the client gets JSON: a lost null or a number with a tail shows only there.
    eq(cjson.decode(cjson.encode(body)), s.body, s.name .. ": body"); eq(headers, s.headers, s.name .. ": headers")
  end
end)
it("T8.3 an unknown ETA is a real null, and stays in the JSON", function()
  local _, body = response.build({ status = "waiting", position = 7, after = 8 }, at(0))
  assert(cjson.encode(body):find('"eta_seconds":null', 1, true), cjson.encode(body))
end)
it("T8.3 the random ranges of the errors, both ends", function()
  for _, reason in ipairs(SHORT) do eq({ after(reason, 0) }, { 1, "1" }, reason); eq({ after(reason, LAST) }, { 1.5, "2" }, reason) end
  eq({ after("queue_full", 0) }, { 7, "7" }); eq({ after("queue_full", LAST) }, { 8.5, "9" })
  eq({ after("unavailable", 0) }, { 1, "1" }); eq({ after("unavailable", LAST) }, { 2, "2" })
end)
it("T8.2 Retry-After is the number of the body rounded up, not the number before rounding", function()
  for _, reason in ipairs({ "ticket_expired", "queue_full", "unavailable" }) do for i = 0, 99 do
    local seconds, header = after(reason, i / 100); eq(header, tostring(math.ceil(seconds)), reason .. " " .. i)
  end end
end)
it("T8.3 a given delay is used as it is, whatever random says", function()
  for _, random in ipairs({ 0, 0.5, LAST }) do eq({ after("unavailable", random, 1) }, { 1, "1" }) end
end)
it("T8.3 waiting: tenths of a second, whole seconds up for an appointment and for the ETA", function()
  local function wait(r) r.status, r.position = "waiting", 5; local _, b, h = response.build(r, at(0)); return { b.retry.after_seconds, h["Retry-After"], b.eta_seconds } end
  eq(wait({ after = 0.5, eta = 0.5 }), { 0.5, "1", 1 }); eq(wait({ after = 1.04, eta = 1 }), { 1, "1", 1 })
  eq(wait({ after = 1.06, eta = 1.0001 }), { 1.1, "2", 2 }); eq(wait({ after = 8.5, eta = 9 }), { 8.5, "9", 9 })
  eq(wait({ after = 0.001, eta = 0.001, nb = 1 }), { 1, "1", 1 }, "never 0 before an appointment")
  eq(wait({ after = 42, eta = 42, nb = 1 }), { 42, "42", 42 }); eq(wait({ after = 42.001, eta = 42.001, nb = 1 }), { 43, "43", 43 })
end)
it("T8.3 admitted has no delay, and the delay of a waiting guest does not depend on random", function()
  local _, body, headers = response.build({ status = "admitted", pass = "P", expires_in = 600 }, function() error("not needed") end)
  eq(body.retry, nil); eq(headers["Retry-After"], nil)
  response.build({ status = "waiting", position = 1, eta = 1, after = 1 }, function() error("not needed") end)
end)
it("T8.2 the result is not changed and nothing is shared between two answers", function()
  local r = { status = "error", reason = "unavailable" }
  local _, b1, h1 = response.build(r, at(0)); b1.message, h1["Cache-Control"] = "changed", "changed"
  local _, b2, h2 = response.build(r, at(0)); eq(r, { status = "error", reason = "unavailable" })
  eq(b2.message, "The queue cannot answer right now."); eq(h2["Cache-Control"], "no-store")
end)
T.done()
