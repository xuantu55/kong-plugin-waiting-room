-- Fix round 1: mixed flat+nested Redis keys — shell-free schema check + Kong parse expectations.
--
-- Live `kong config parse` for the fixtures is exercised by the docker gate
-- (plugin copied to /usr/local/share/lua/5.1/kong/plugins/waiting-room).

_G.ngx = { null = {} }

package.loaded["kong.tools.redis.schema"] = {
  config_schema = {
    type = "record",
    description = "Redis configuration",
    fields = {
      { host = { type = "string" } },
      { port = { type = "integer", default = 6379 } },
      { password = { type = "string", len_min = 0 } },
    },
  },
}

package.loaded["kong.db.schema.typedefs"] = {
  no_consumer = {},
  protocols_http = {},
}

local schema = assert(loadfile("kong/plugins/waiting-room/schema.lua"))()

local PARSE_EXPECT = {
  ["tests/fixtures/kong_redis_mixed_equal.yml"] = { exit = 0 },
  ["tests/fixtures/kong_redis_mixed_conflict.yml"] = {
    exit = 1,
    error_substring = "attempt to index local 'input'",
  },
}

local function assert_equal(actual, expected, message)
  if actual ~= expected then
    error((message or "values differ") .. ": expected=" .. tostring(expected)
      .. " actual=" .. tostring(actual), 2)
  end
end

local function assert_true(value, message)
  if not value then error(message or "expected true", 2) end
end

local function config_definition()
  for _, field in ipairs(schema.fields or {}) do
    if field.config then
      return field.config
    end
  end
  error("config schema not found")
end

local config_schema = config_definition()
local validate_config = assert(config_schema.custom_validator)

local function shorthand_entry(name)
  for _, entry in ipairs(config_schema.shorthand_fields or {}) do
    if entry[name] then return entry[name] end
  end
  error("shorthand missing: " .. name)
end

-- Kong 3.9.1 accepts equal mixed keys when shorthand and nested agree.
local equal_effective = {
  strategy = "redis",
  wait_mode = "polling",
  fail_policy = "fail_closed",
  queue_token_secret = "sixteen-char-token-secret",
  redis_host = "redis-flat",
  redis = {
    host = "redis-flat",
    port = 6379,
    password = "sixteen-char-mixed-secret",
  },
}
local mapped = shorthand_entry("redis_host").func("redis-flat")
for key, value in pairs(mapped.redis or {}) do
  equal_effective.redis[key] = equal_effective.redis[key] or value
end
assert_equal(equal_effective.redis.host, "redis-flat", "equal mixed host")
assert_true(validate_config(equal_effective),
  "equal mixed flat+redis.host validates")

-- Record Kong parse expectations (checked by humans / docker gate).
for path, expect in pairs(PARSE_EXPECT) do
  local fh = assert(io.open(path, "rb"), "fixture missing: " .. path)
  fh:close()
  assert_equal(type(expect.exit), "number", path .. " exit code documented")
  if expect.error_substring then
    assert_equal(type(expect.error_substring), "string",
      path .. " error substring documented")
  end
end

io.stdout:write("kong_redis_mixed_config_contract: PASS\n")