-- In-process Redis model for contract tests: runs the plugin's real script
-- text against hashes and sorted sets kept in Lua tables, with the reply
-- conversions of Redis 7 scripting:
--   * redis.call arguments: Lua numbers are sent as "%.17g" strings;
--   * redis.call replies: integers -> numbers, bulk -> strings, nil bulk ->
--     false, arrays -> tables;
--   * script return values: numbers are truncated to integers, tables become
--     arrays (up to the first nil), false/nil become a nil reply;
--   * error("X") in a script becomes an "ERR user_script:..." error reply.
-- Only the commands the V7 scripts use are modelled. TIME comes from the
-- `time` function given to new(), so a test controls when a script "runs".

local floor = math.floor
local format = string.format
local huge = math.huge

local M = {}

local function num_arg(value)
  if type(value) == "number" then return format("%.17g", value) end
  return tostring(value)
end

local function score_string(value)
  if value == huge then return "inf" end
  if value == -huge then return "-inf" end
  return format("%.17g", value)
end

local function parse_score(text)
  if text == "+inf" or text == "inf" then return huge end
  if text == "-inf" then return -huge end
  local value = tonumber(text)
  if not value or value ~= value then error("ERR value is not a valid float", 0) end
  return value
end

-- "(x" is exclusive.
local function parse_bound(text)
  if text:sub(1, 1) == "(" then return parse_score(text:sub(2)), true end
  return parse_score(text), false
end

local function in_range(score, min, min_ex, max, max_ex)
  if min_ex then if score <= min then return false end
  elseif score < min then return false end
  if max_ex then if score >= max then return false end
  elseif score > max then return false end
  return true
end

function M.new(time_fn)
  local self = { data = {}, time = time_fn, calls = 0, commands = {} }

  local function zset(key, create)
    local value = self.data[key]
    if value == nil then
      if not create then return nil end
      value = { kind = "zset", scores = {} }
      self.data[key] = value
    end
    if value.kind ~= "zset" then
      error("WRONGTYPE Operation against a key holding the wrong kind of value", 0)
    end
    return value
  end

  local function hash(key, create)
    local value = self.data[key]
    if value == nil then
      if not create then return nil end
      value = { kind = "hash", fields = {} }
      self.data[key] = value
    end
    if value.kind ~= "hash" then
      error("WRONGTYPE Operation against a key holding the wrong kind of value", 0)
    end
    return value
  end

  local function drop_if_empty(key)
    local value = self.data[key]
    if not value then return end
    local container = value.kind == "zset" and value.scores or value.fields
    if next(container) == nil then self.data[key] = nil end
  end

  local function sorted(z)
    local list = {}
    for member, score in pairs(z.scores) do
      list[#list + 1] = { member = member, score = score }
    end
    table.sort(list, function(a, b)
      if a.score == b.score then return a.member < b.member end
      return a.score < b.score
    end)
    return list
  end

  local commands = {}

  function commands.TIME()
    local now = self.time()
    local seconds = floor(now)
    local micro = floor((now - seconds) * 1000000)
    if micro > 999999 then micro = 999999 end
    return { tostring(seconds), tostring(micro) }
  end

  function commands.EXISTS(...)
    local count = 0
    for _, key in ipairs({ ... }) do
      if self.data[key] then count = count + 1 end
    end
    return count
  end

  function commands.EXPIRE(key)
    return self.data[key] and 1 or 0
  end

  function commands.HGET(key, field)
    local h = hash(key)
    local value = h and h.fields[field]
    if value == nil then return false end
    return value
  end

  function commands.HMGET(key, ...)
    local h = hash(key)
    local out = {}
    for index, field in ipairs({ ... }) do
      local value = h and h.fields[field]
      out[index] = value == nil and false or value
    end
    return out
  end

  function commands.HSET(key, ...)
    local args = { ... }
    if #args == 0 or #args % 2 ~= 0 then
      error("ERR wrong number of arguments for 'hset' command", 0)
    end
    local h = hash(key, true)
    local added = 0
    for index = 1, #args, 2 do
      if h.fields[args[index]] == nil then added = added + 1 end
      h.fields[args[index]] = args[index + 1]
    end
    return added
  end

  function commands.HDEL(key, ...)
    local h = hash(key)
    if not h then return 0 end
    local removed = 0
    for _, field in ipairs({ ... }) do
      if h.fields[field] ~= nil then
        h.fields[field] = nil
        removed = removed + 1
      end
    end
    drop_if_empty(key)
    return removed
  end

  function commands.HINCRBY(key, field, increment)
    local h = hash(key, true)
    local current = tonumber(h.fields[field] or "0")
    local delta = tonumber(increment)
    if not current or not delta or current ~= floor(current) then
      error("ERR hash value is not an integer", 0)
    end
    local value = current + delta
    h.fields[field] = format("%d", value)
    return value
  end

  function commands.ZADD(key, ...)
    local args = { ... }
    local xx, nx = false, false
    local index = 1
    while args[index] == "XX" or args[index] == "NX" do
      if args[index] == "XX" then xx = true else nx = true end
      index = index + 1
    end
    if (#args - index + 1) < 2 or (#args - index + 1) % 2 ~= 0 then
      error("ERR syntax error", 0)
    end
    local pairs_list = {}
    for i = index, #args, 2 do
      pairs_list[#pairs_list + 1] = { parse_score(args[i]), args[i + 1] }
    end
    local z = zset(key, not xx)
    if not z then return 0 end
    local added = 0
    for _, item in ipairs(pairs_list) do
      local exists = z.scores[item[2]] ~= nil
      if (not xx or exists) and (not nx or not exists) then
        if not exists then added = added + 1 end
        z.scores[item[2]] = item[1]
      end
    end
    drop_if_empty(key)
    return added
  end

  function commands.ZREM(key, ...)
    local z = zset(key)
    if not z then return 0 end
    local removed = 0
    for _, member in ipairs({ ... }) do
      if z.scores[member] ~= nil then
        z.scores[member] = nil
        removed = removed + 1
      end
    end
    drop_if_empty(key)
    return removed
  end

  function commands.ZSCORE(key, member)
    local z = zset(key)
    local score = z and z.scores[member]
    if score == nil then return false end
    return score_string(score)
  end

  function commands.ZCARD(key)
    local z = zset(key)
    if not z then return 0 end
    local count = 0
    for _ in pairs(z.scores) do count = count + 1 end
    return count
  end

  function commands.ZCOUNT(key, min_text, max_text)
    local z = zset(key)
    if not z then return 0 end
    local min, min_ex = parse_bound(min_text)
    local max, max_ex = parse_bound(max_text)
    local count = 0
    for _, score in pairs(z.scores) do
      if in_range(score, min, min_ex, max, max_ex) then count = count + 1 end
    end
    return count
  end

  function commands.ZRANK(key, member)
    local z = zset(key)
    if not z or z.scores[member] == nil then return false end
    for index, item in ipairs(sorted(z)) do
      if item.member == member then return index - 1 end
    end
    return false
  end

  function commands.ZRANGE(key, start_text, stop_text, ...)
    local withscores = false
    for _, option in ipairs({ ... }) do
      if option == "WITHSCORES" then withscores = true end
    end
    local z = zset(key)
    if not z then return {} end
    local list = sorted(z)
    local n = #list
    local first, last = tonumber(start_text), tonumber(stop_text)
    if first < 0 then first = n + first end
    if last < 0 then last = n + last end
    if first < 0 then first = 0 end
    local out = {}
    for index = first + 1, math.min(last + 1, n) do
      out[#out + 1] = list[index].member
      if withscores then out[#out + 1] = score_string(list[index].score) end
    end
    return out
  end

  function commands.ZRANGEBYSCORE(key, min_text, max_text, ...)
    local options = { ... }
    local withscores, offset, count = false, 0, -1
    local index = 1
    while index <= #options do
      local option = options[index]
      if option == "WITHSCORES" then
        withscores = true
        index = index + 1
      elseif option == "LIMIT" then
        offset = tonumber(options[index + 1])
        count = tonumber(options[index + 2])
        index = index + 3
      else
        error("ERR syntax error", 0)
      end
    end
    local z = zset(key)
    if not z then return {} end
    local min, min_ex = parse_bound(min_text)
    local max, max_ex = parse_bound(max_text)
    local out = {}
    local skipped, taken = 0, 0
    for _, item in ipairs(sorted(z)) do
      if in_range(item.score, min, min_ex, max, max_ex) then
        if skipped < offset then
          skipped = skipped + 1
        elseif count < 0 or taken < count then
          taken = taken + 1
          out[#out + 1] = item.member
          if withscores then out[#out + 1] = score_string(item.score) end
        end
      end
    end
    return out
  end

  local function call(name, ...)
    local fn = commands[string.upper(name)]
    self.commands[string.upper(name)] = (self.commands[string.upper(name)] or 0) + 1
    if not fn then error("ERR unknown command '" .. tostring(name) .. "'", 0) end
    local args = { ... }
    for index = 1, select("#", ...) do args[index] = num_arg(args[index]) end
    if self.trace then self.trace[#self.trace + 1] = { name = string.upper(name), args = args } end
    return fn(unpack(args, 1, select("#", ...)))
  end

  local redis_api = {
    call = call,
    pcall = function(...)
      local ok, result = pcall(call, ...)
      if ok then return result end
      return { err = tostring(result) }
    end,
    error_reply = function(message) return { err = message } end,
    status_reply = function(message) return { ok = message } end,
  }

  local function convert(value)
    local kind = type(value)
    if kind == "number" then
      if value >= 0 then return floor(value) end
      return -floor(-value)
    end
    if kind == "string" then return value end
    if kind == "boolean" then return value and 1 or M.NULL end
    if value == nil then return M.NULL end
    if kind == "table" then
      if value.err then error(value.err, 0) end
      if value.ok then return value.ok end
      local out = {}
      local index = 1
      while value[index] ~= nil do
        out[index] = convert(value[index])
        index = index + 1
      end
      return out
    end
    error("unsupported script return type " .. kind, 0)
  end

  local compiled = {}

  -- Run one script. Returns the converted reply, or nil and the error text.
  function self.eval(source, keys, arguments)
    self.calls = self.calls + 1
    local chunk = compiled[source]
    if not chunk then
      chunk = assert((loadstring or load)(source, "=user_script"))
      compiled[source] = chunk
    end
    local argv = {}
    for index, value in ipairs(arguments or {}) do argv[index] = tostring(value) end
    local env = {
      redis = redis_api, KEYS = keys or {}, ARGV = argv,
      string = string, math = math, table = table, tonumber = tonumber,
      tostring = tostring, type = type, pairs = pairs, ipairs = ipairs,
      unpack = unpack, error = error, pcall = pcall, next = next,
      select = select, assert = assert,
    }
    setfenv(chunk, env)
    local ok, result = pcall(chunk)
    if not ok then return nil, "ERR " .. tostring(result) end
    local converted_ok, converted = pcall(convert, result)
    if not converted_ok then return nil, "ERR " .. tostring(converted) end
    return converted
  end

  function self.zscore(key, member)
    local z = self.data[key]
    return z and z.kind == "zset" and z.scores[member] or nil
  end

  function self.zmembers(key)
    local z = self.data[key]
    local out = {}
    if z and z.kind == "zset" then
      for member, score in pairs(z.scores) do out[member] = score end
    end
    return out
  end

  function self.zlive(key, at)
    local count = 0
    for _, score in pairs(self.zmembers(key)) do
      if score >= at then count = count + 1 end
    end
    return count
  end

  function self.hget(key, field)
    local h = self.data[key]
    return h and h.kind == "hash" and h.fields[field] or nil
  end

  return self
end

-- Nil element inside an array reply (a test may swap in ngx.null).
M.NULL = false

return M
