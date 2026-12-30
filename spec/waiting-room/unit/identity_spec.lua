-- Who the guest is.
local T = require "t"
local cjson = require "cjson"
local b64 = require("ngx.base64").encode_base64url
local identity = require "kong.plugins.waiting-room.identity"
local it, eq = T.it, T.eq

-- o: consumer, credential, claims (a table, or the raw JSON of the payload), token, headers
local function kong_of(o)
  local token = o.token
  if o.claims then
    local json = type(o.claims) == "string" and o.claims or cjson.encode(o.claims)
    token = b64('{"alg":"HS256","typ":"JWT"}') .. "." .. b64(json) .. "." .. b64("signature")
  end
  return {
    client = { get_consumer = function() return o.consumer and { id = o.consumer } end, get_credential = function() return o.credential and { id = o.credential } end },
    ctx = { shared = { authenticated_jwt_token = token } },
    -- As in Kong: names in small letters, and who asks this table for a name that is not there gets the one with dashes.
    request = { get_headers = function(max)
      eq(max, 1000, "the most that Kong reads"); local t = {}
      for k, v in pairs(o.headers or {}) do t[k:lower()] = v end
      return setmetatable(t, { __index = function(t, k) return rawget(t, (k:lower():gsub("_", "-"))) end }), o.cut and "truncated" or nil
    end },
  }
end
local function get(source, o, name) return identity.get({ identity = { source = source, name = name } }, kong_of(o)) end
local function claim(json, consumer) return get("jwt_claim", { consumer = consumer or "c1", credential = "k1", claims = json }, "sub") end
-- n: how many there are. A nil would vanish from the list, and the case would pass with nobody in it.
local function differ(n, list)
  local seen, count = {}, 0
  for i, v in pairs(list) do eq(type(v), "string", "identity " .. i); assert(not seen[v], tostring(i) .. " is the same guest as " .. tostring(seen[v])); seen[v] = i; count = count + 1 end
  eq(count, n, "how many of them are somebody")
end

it("T2.1 the four sources", function()
  differ(4, { consumer = get("consumer", { consumer = "x", credential = "x" }), credential = get("credential", { consumer = "x", credential = "x" }),
    claim = get("jwt_claim", { consumer = "x", credential = "x", claims = { sub = "x" } }, "sub"), header = get("header", { consumer = "x", headers = { ["x-user"] = "x" } }, "X-User") })
  eq(get("consumer", { consumer = "x", credential = "1" }), get("consumer", { consumer = "x", credential = "2" }), "the credential does not matter here")
  differ(2, { get("credential", { consumer = "x", credential = "1" }), get("credential", { consumer = "x", credential = "2" }) })
  differ(2, { get("consumer", { consumer = "x", credential = "1" }), get("consumer", { consumer = "y", credential = "1" }) })
end)
it("T2.1 an anonymous consumer (no credential) and a guest without any are nobody", function()
  for _, source in ipairs({ "consumer", "credential", "jwt_claim" }) do
    eq(get(source, {}, "sub"), nil, source); eq(get(source, { consumer = "anonymous" }, "sub"), nil, source)
    eq(get(source, { consumer = "anonymous", claims = { sub = "a" } }, "sub"), nil, source)
  end
  eq(get("jwt_claim", { consumer = "c1", credential = "k1" }, "sub"), nil, "another way to log in, no JWT")
end)
it("T2.1 an anonymous consumer has a UUID like any other: only the missing credential tells", function()
  local uuid = "7f1c0f8e-6d0b-4c57-9f53-0c1b9c2f1a11"
  for _, source in ipairs({ "consumer", "credential", "jwt_claim" }) do eq(get(source, { consumer = uuid, claims = { sub = "a" } }, "sub"), nil, source) end
  eq(type(get("consumer", { consumer = "anonymous", credential = "k" })), "string", "no name is special")
end)
it("T2.1 a header: with or without a consumer, never empty", function()
  local function header(v, consumer) return get("header", { consumer = consumer, credential = consumer, headers = { ["x-user"] = v } }, "X-User") end
  differ(4, { header("a"), header("b"), header("a", "c1"), header("a", "c2") }); eq(header("a"), header("a")); eq(header(nil), nil); eq(header(""), nil)
end)
it("T45 a header: only the exact name, whatever the guest adds", function()
  local function header(h, name) return get("header", { headers = h }, name or "X-User-Id") end
  local alice = header({ ["X-User-Id"] = "alice" }); eq(type(alice), "string")
  for _, other in ipairs({ "X_User_Id", "X_User-Id", "x-user_id" }) do
    eq(header({ ["X-User-Id"] = "alice", [other] = "1" }), alice, other .. " beside the one that a proxy has set")
    eq(header({ [other] = "bob" }), nil, other .. " alone")
  end
  eq(type(header({ X_User = "bob" }, "X_User")), "string", "a name with an underscore, as configured"); eq(header({ ["X-User"] = "bob" }, "X_User"), nil)
  eq(header({ ["X-User-Id"] = { "alice", "bob" } }), nil, "two of them: nobody knows which one is the guest")
  eq(type(header({ ["X-User-Id"] = "Doe, Jane" })), "string", "a comma in the value")
  eq(get("header", { headers = { ["X-User-Id"] = "alice" }, cut = true }, "X-User-Id"), nil, "more headers than Kong reads: there may be a second one")
end)
it("T2.2 one claim value under two consumers is two guests", function() differ(2, { claim({ sub = "123" }, "c1"), claim({ sub = "123" }, "c2") }) end)
it("T2.2 the number 123 and the text 123 are two guests; whole numbers up to 2^53 - 1", function()
  differ(7, { claim('{"sub":123}'), claim('{"sub":"123"}'), claim('{"sub":-123}'), claim('{"sub":0}'), claim('{"sub":9007199254740991}'), claim('{"sub":9007199254740990}'), claim('{"sub":-9007199254740991}') })
  eq(claim('{"sub":123}'), claim('{"sub":123}'))
end)
it("T2.2 the claim is read from the JSON, not searched in its text", function()
  local want = claim('{"sub":123}'); eq(type(want), "string")
  for _, json in ipairs({ '{"sub" : 123}', '{ "a": {"sub":5}, "sub":123 }', '{"a":"\\"sub\\":5","sub":123}', '{"\\u0073ub":123}', '{"sub":1.23e2}' }) do eq(claim(json), want, json) end
  eq(claim('{"a":{"sub":5}}'), nil, "a nested one is another claim")
end)
it("T2.2 values that name nobody", function()
  for _, v in ipairs({ "9007199254740992", "9007199254740993", "-9007199254740992", "1e300", "1.5", '""', "{}", '{"a":1}', "[1]", "true", "false", "null" }) do eq(claim('{"sub":' .. v .. "}"), nil, v) end
  eq(claim('{"other":"a"}'), nil); eq(claim("{}"), nil)
end)
it("T2.2 a token that cannot be read is nobody, not a crash", function()
  for _, token in ipairs({ "", "a", "a.b", "a.b.c", "....", b64("{}") .. "." .. b64("[]") .. ".x", b64("{}") .. "." .. b64("1") .. ".x" }) do
    eq(get("jwt_claim", { consumer = "c1", credential = "k1", token = token }, "sub"), nil, token)
  end
end)
it("T2.3 the parts are joined with their lengths", function()
  differ(4, { claim({ sub = "c" }, "ab"), claim({ sub = "bc" }, "a"), claim({ sub = "2:c" }, "ab"), claim({ sub = "s1:c" }, "ab") })
  differ(4, { identity.sub("ab", "c"), identity.sub("a", "bc"), identity.sub("a", "2:bc"), identity.sub("ab", "") })
end)
it("T2.3 sub: 128 bits of SHA-256 in hex, another one in each queue", function()
  local who = claim({ sub = "alice" }); eq(identity.sub("q", who):match("^%x+$"), identity.sub("q", who)); eq(#identity.sub("q", who), 32)
  differ(2, { identity.sub("q", who), identity.sub("r", who) })
  -- Fixed for good: another formula would drop every ticket at an upgrade. sha256("4:loanabc")
  eq(identity.sub("loan", "abc"), "4674f69497a03b704c6b15929e9fb248")
end)
T.done()
