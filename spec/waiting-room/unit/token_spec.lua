-- Tickets and passes.
local T = require "t"
local cjson = require "cjson"
local hmac = require "resty.openssl.hmac"
local base64 = require "ngx.base64"
local lib, validators = require "resty.jwt", require "resty.jwt-validators"
-- Counts the calls of the library. In place before token.lua loads, because it may keep the functions.
local calls = 0
for name, f in pairs(lib) do if type(f) == "function" then lib[name] = function(...) calls = calls + 1; return f(...) end end end
local token = require "kong.plugins.waiting-room.token"
local it, eq, near = T.it, T.eq, T.near
local b64, unb64 = base64.encode_base64url, base64.decode_base64url
local NOW, G = 1700000000.25, ("A"):rep(22)
local A, B = { id = "a", secret = ("a"):rep(32) }, { id = "b", secret = ("b"):rep(40) }
local KEYS, SUB, OTHER = { A }, ("1"):rep(32), ("2"):rep(32)

local function ticket(o, ttl, keys)
  local c = { q = "loan", sub = SUB, g = G, n = 7 }; for k, v in pairs(o or {}) do c[k] = v end
  return token.sign_ticket(keys or KEYS, c, NOW, ttl or 14400)
end
local function pass(o, ttl, keys, from)
  local c = { q = "loan", sub = SUB }; for k, v in pairs(o or {}) do c[k] = v end
  return token.sign_pass(keys or KEYS, c, from or NOW, ttl or 600)
end
local function check(jwt, now, typ, q, sub, keys) return token.check(keys or KEYS, jwt, typ or "wr-ticket", q or "loan", sub or SUB, now or NOW) end
local function refused(why, what, ...) local claims, err = check(...); eq({ claims == nil, err }, { true, why }, what) end
local function parts(jwt) local h, p, s = jwt:match("^([^.]+)%.([^.]+)%.([^.]+)$"); return cjson.decode(unb64(h)), cjson.decode(unb64(p)), s end
-- Signs by hand: header and claims may be tables or raw JSON.
local function forge(header, claims, secret, digest)
  local function part(x) return b64(type(x) == "string" and x or cjson.encode(x)) end
  local text = part(header) .. "." .. part(claims)
  return text .. "." .. b64(assert(hmac.new(secret or A.secret, digest or "sha256")):final(text))
end
local function claims_of(o)
  local c = { typ = "wr-ticket", q = "loan", sub = SUB, g = G, n = 7, iat = 1700000000, exp = 1700014400 }
  for k, v in pairs(o or {}) do c[k] = v end; return c
end
local HEAD = { alg = "HS256", typ = "JWT", kid = "a" }

it("T2.4 a ticket and a pass, there and back, signed with HS256", function()
  local jwt, exp = ticket(); local h, p = parts(jwt); eq(h.alg, "HS256"); eq(h.kid, "a")
  eq(p, { typ = "wr-ticket", q = "loan", sub = SUB, g = G, n = 7, iat = p.iat, exp = exp }); near(p.iat, NOW, 1); near(exp, NOW + 14400, 1)
  eq(check(jwt), p); eq((check((ticket({ n = 2 ^ 46 + 1 })))).n, 2 ^ 46 + 1)
  local jwt2, exp2 = pass(); local _, p2 = parts(jwt2); eq(p2, { typ = "wr-pass", q = "loan", sub = SUB, iat = p2.iat, exp = exp2 }); near(exp2, NOW + 600, 1)
  eq(check(jwt2, nil, "wr-pass"), p2); eq(check(forge(HEAD, claims_of())), claims_of(), "a token made by hand is a good one, so the refusals below mean something")
end)
it("T2.4 refused: another algorithm, a broken header, more or fewer parts", function()
  local good = claims_of()
  for what, jwt in pairs({
    none = b64('{"alg":"none","kid":"a"}') .. "." .. b64(cjson.encode(good)) .. ".", none_signed = forge({ alg = "none", kid = "a" }, good),
    HS512 = forge({ alg = "HS512", kid = "a" }, good, nil, "sha512"), RS256 = forge({ alg = "RS256", kid = "a" }, good), lower = forge({ alg = "hs256", kid = "a" }, good),
    ["no alg"] = forge({ kid = "a" }, good), ["alg a table"] = forge('{"alg":["HS256"],"kid":"a"}', good), ["alg null"] = forge('{"alg":null,"kid":"a"}', good),
    enc = forge({ alg = "HS256", kid = "a", enc = "A256GCM" }, good), ["enc dir"] = forge({ alg = "dir", enc = "A128CBC-HS256", kid = "a" }, good),
    ["no kid"] = forge({ alg = "HS256" }, good), ["other kid"] = forge({ alg = "HS256", kid = "z" }, good), ["kid a number"] = forge('{"alg":"HS256","kid":1}', good),
    ["kid a table"] = forge('{"alg":"HS256","kid":{}}', good), ["kid null"] = forge('{"alg":"HS256","kid":null}', good),
    ["header a list"] = forge("[]", good), ["header a number"] = forge("1", good), ["header null"] = forge("null", good), ["header text"] = forge('"x"', good), ["header not JSON"] = forge("{", good),
    ["4 parts"] = forge(HEAD, good) .. ".x", ["5 parts"] = forge(HEAD, good) .. ".x.y", ["2 parts"] = forge(HEAD, good):match("^[^.]+%.[^.]+"), ["claims not JSON"] = forge(HEAD, "{"),
    ["claims a number"] = forge(HEAD, "1"), ["claims null"] = forge(HEAD, "null"), rubbish = "rubbish", dots = "...", ["two dots"] = "..", empty = "", spaces = " ", bytes = "\0\255.\1.\2", long = ("a"):rep(9000),
  }) do refused("invalid", what, jwt) end
  refused("invalid", "no token", nil)
end)
it("T2.4 refused: another key, a changed payload or signature", function()
  local jwt = ticket(); local h, p, s = jwt:match("^([^.]+)%.([^.]+)%.([^.]+)$")
  refused("invalid", "wrong secret", forge(HEAD, claims_of(), B.secret)); refused("invalid", "a number of somebody else", h .. "." .. b64(cjson.encode(claims_of({ n = 1 }))) .. "." .. s)
  refused("invalid", "signature cut", h .. "." .. p .. "." .. s:sub(1, -2)); refused("invalid", "no signature", h .. "." .. p .. "."); refused("invalid", "signature of another token", h .. "." .. p .. "." .. select(3, pass():match("^([^.]+)%.([^.]+)%.([^.]+)$")))
  for i = 1, #s do local c = s:sub(i, i) == "A" and "B" or "A"; if i < #s then refused("invalid", "byte " .. i, h .. "." .. p .. "." .. s:sub(1, i - 1) .. c .. s:sub(i + 1)) end end
end)
it("T2.4 refused: a ticket as a pass and back, another queue, another user", function()
  refused("invalid", "ticket as pass", ticket(), nil, "wr-pass"); refused("invalid", "pass as ticket", pass()); refused("invalid", "queue", ticket(), nil, nil, "other"); refused("invalid", "user", ticket(), nil, nil, nil, OTHER)
end)
it("T2.4 refused: a claim that is missing or of another type, though the signature is good", function()
  for k, wrong in pairs({ g = 5, n = "7", iat = "1", nb = "x" }) do
    local c = claims_of({ [k] = wrong }); refused("invalid", k .. " of another type", forge(HEAD, c)); refused("invalid", k .. " null", forge(HEAD, claims_of({ [k] = cjson.null })))
    c[k] = nil; if k ~= "nb" then refused("invalid", "no " .. k, forge(HEAD, c)) end
  end
  local p = { typ = "wr-pass", q = "loan", sub = SUB, iat = 1, exp = 1800000000 }; eq(type(check(forge(HEAD, p), nil, "wr-pass")), "table", "a pass has no number")
  for _, k in ipairs({ "iat", "exp" }) do
    local c = { typ = "wr-pass", q = "loan", sub = SUB, iat = 1, exp = 1800000000 }
    c[k] = nil; refused("invalid", "a pass without " .. k, forge(HEAD, c), nil, "wr-pass"); c[k] = "1800000000"; refused("invalid", "a pass with a text as " .. k, forge(HEAD, c), nil, "wr-pass")
  end
  p.dry = "yes"; refused("invalid", "dry is no boolean", forge(HEAD, p), nil, "wr-pass")
end)
it("T2.4 refused: a number that no queue gives: whole, from 1, below 10^14", function()
  for _, n in ipairs({ "7.5", "0", "-1", "100000000000000", "1e300", "0.5" }) do refused("invalid", "n " .. n, forge(HEAD, (cjson.encode(claims_of()):gsub('"n":7', '"n":' .. n)))) end
  for _, n in ipairs({ 1, 99999999999999 }) do eq((check((ticket({ n = n })))).n, n) end
end)
it("T2.4 refused: no end, or an end that is no number", function()
  local c = claims_of(); c.exp = nil; refused("invalid", "no exp", forge(HEAD, c)); refused("invalid", "text", forge(HEAD, claims_of({ exp = "1800000000" }))); refused("invalid", "null", forge(HEAD, claims_of({ exp = cjson.null })))
end)
local function ends()
  local jwt, exp = ticket(); eq(type(check(jwt, exp)), "table"); eq(type(check(jwt, exp + 4.9)), "table"); refused("expired", "5.1 s late", jwt, exp + 5.1); refused("expired", "a day late", jwt, exp + 86400)
  eq(type(check(jwt, NOW - 3600)), "table", "a clock behind the one that signed")
  local p, last = pass(); eq(type(check(p, last + 4.9, "wr-pass")), "table"); refused("expired", "pass", p, last + 5.1, "wr-pass")
end
it("T2.5 5 s of slack for clocks that differ", ends)
it("T2.5 the switches that another plugin sets on the shared library change nothing, and stay as they were", function()
  local before = validators.get_system_leeway and validators.get_system_leeway()
  validators.set_system_leeway(100000); lib:set_alg_whitelist({ RS256 = 1 }); local list = lib.alg_whitelist
  if lib.set_payload_encoder then lib:set_payload_encoder(function() return '{"typ":"wr-pass"}' end) end
  if lib.set_payload_decoder then lib:set_payload_decoder(function() return { exp = 9e9 } end) end
  local ok, err = pcall(function()
    ends(); refused("invalid", "HS512", forge({ alg = "HS512", kid = "a" }, claims_of(), nil, "sha512"))
    eq(lib.alg_whitelist == list, true, "the list of algorithms"); eq(list, { RS256 = 1 })
    if validators.get_system_leeway then eq(validators.get_system_leeway(), 100000, "the leeway") end
  end)
  lib.payload_encoder, lib.payload_decoder = nil, nil; lib:set_alg_whitelist(nil); validators.set_system_leeway(before or 0); if not ok then error(err, 0) end
  ends(); eq(lib.alg_whitelist, nil)
end)
it("T2.9 the end is looked at last: a token that is wrong and too old is invalid", function()
  local old = claims_of({ exp = 1600000000 }); refused("expired", "only too old", forge(HEAD, old))
  refused("invalid", "signature", forge(HEAD, old, B.secret)); refused("invalid", "typ", forge(HEAD, claims_of({ exp = 1600000000, typ = "wr-pass" })))
  refused("invalid", "queue", forge(HEAD, claims_of({ exp = 1600000000, q = "x" }))); refused("invalid", "user", forge(HEAD, claims_of({ exp = 1600000000, sub = OTHER })))
end)
it("T2.9 another algorithm never reaches the library", function()
  check(ticket()); assert(calls > 0, "the library is used for a good token")
  for _, h in ipairs({ { alg = "RS256", kid = "a" }, { alg = "none", kid = "a" }, { alg = "dir", enc = "A128CBC-HS256", kid = "a" }, { alg = "HS256", enc = "A256GCM", kid = "a" }, { alg = "HS256", kid = "z" } }) do
    local jwt = forge(h, claims_of()); calls = 0; refused("invalid", h.alg, jwt); eq(calls, 0, "calls of the library with " .. h.alg)
  end
end)
it("T2.6 changing the key in three steps refuses nobody; taking a key away refuses its tokens at once", function()
  local steps, made = { { A }, { A, B }, { B, A }, { B } }, {}
  for i = 1, 3 do
    made[i] = ticket(nil, nil, steps[i]); eq((parts(made[i])).kid, i < 3 and "a" or "b")
    -- A node that is one step behind or ahead takes the token as well.
    for j = math.max(1, i - 1), math.min(3, i + 1) do eq(type(check(made[i], nil, nil, nil, nil, steps[j])), "table", i .. " read at " .. j) end
  end
  eq(type(check(made[3], nil, nil, nil, nil, steps[4])), "table"); refused("invalid", "the old key", made[1], nil, nil, nil, nil, steps[4]); refused("invalid", "the old key", made[2], nil, nil, nil, nil, steps[4])
end)
it("T2.7 a ticket with an appointment lives at least 10 s longer than it, and is never early", function()
  for _, c in ipairs({ { 600, 1199.999 }, { 600, 42.1234567 }, { 14400, 100 }, { 600, 590.5 } }) do
    local nb = NOW + c[2]; local jwt, exp = ticket({ nb = nb }, c[1]); local got = check(jwt)
    assert(exp >= nb + 10, "exp " .. exp - NOW); assert(exp >= NOW + c[1] - 1, "ttl"); eq(got.exp, exp)
    assert(got.nb >= nb and got.nb <= nb + 0.0021, ("nb moved by %.6f"):format(got.nb - nb)); assert(exp >= got.nb + 10)
  end
end)
it("T2.7 the end that is returned is the end in the token, whatever the clock says", function()
  for _, f in ipairs({ 0, 0.1234567, 0.5, 0.9999999 }) do
    local jwt, exp = token.sign_ticket(KEYS, { q = "loan", sub = SUB, g = G, n = 7 }, 1700000000 + f, 600); local _, p = parts(jwt); eq(p.exp, exp, f); eq(p.iat <= 1700000000 + f, true, "never signed in the future"); near(exp, 1700000600 + f, 1)
    jwt, exp = token.sign_pass(KEYS, { q = "loan", sub = SUB }, 1700000000 + f, 600); _, p = parts(jwt); eq(p.exp, exp, f); near(exp, 1700000600 + f, 1)
  end
end)
it("T2.8 dry only when asked for; the life of a pass starts at `from`", function()
  eq(check((pass({ dry = true })), nil, "wr-pass").dry, true)
  for _, v in ipairs({ false }) do eq(check((pass({ dry = v })), nil, "wr-pass").dry, nil) end; eq(check((pass()), nil, "wr-pass").dry, nil)
  local _, early = pass(nil, 600, nil, NOW - 8); near(early, NOW + 592, 1)
end)
it("T2.10 a key shorter than 32 bytes is no key: a vault that has no answer gives an empty secret", function()
  for _, secret in ipairs({ "", ("a"):rep(31), false }) do
    local bad = { id = "a", secret = secret or nil }
    local jwt, err = ticket(nil, nil, { bad }); eq(jwt, nil); eq(type(err), "string"); jwt, err = pass(nil, nil, { bad, B }); eq(jwt, nil, "the second key does not step in"); eq(type(err), "string")
    if secret then refused("invalid", "forged with a known key", forge(HEAD, claims_of(), secret == "" and "\0" or secret), nil, nil, nil, nil, { bad }) end
  end
  eq(type(check((ticket(nil, nil, { B })), nil, nil, nil, nil, { { id = "a", secret = "" }, B })), "table", "the good keys go on")
end)
it("T2.4 the claims given and the keys are not changed", function()
  local c, k = { q = "loan", sub = SUB, g = G, n = 7, nb = NOW + 5.12345 }, { { id = "a", secret = A.secret } }
  token.sign_ticket(k, c, NOW, 600); eq(c, { q = "loan", sub = SUB, g = G, n = 7, nb = NOW + 5.12345 }); eq(k, { { id = "a", secret = A.secret } })
end)
it("T2.8 an appointment is the first whole millisecond that is not earlier, and stays put when it is rounded again", function()
  eq(token.appointment(1800007447.000003576), 1800007447.001); eq(token.appointment(2147483791.031), 2147483791.031)
  for _, from in ipairs({ 1700000000, 2147483700, 9000000000 }) do
    for i = 1, 20000 do
      local nb = from + i * 0.0123457; local ms = token.appointment(nb)
      assert(ms >= nb and ms - nb < 0.001001, ("%.6f became %.6f"):format(nb, ms)); assert(token.appointment(ms) == ms, ("%.6f moved"):format(ms))
    end
  end
end)
T.done()
