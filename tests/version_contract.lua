-- handler.VERSION must match the top release heading in CHANGELOG.md

local function assert_equal(actual, expected, message)
  if actual ~= expected then
    error((message or "values differ") .. ": expected=" .. tostring(expected)
      .. " actual=" .. tostring(actual), 2)
  end
end

local function read_file(path)
  local fh, err = io.open(path, "r")
  if not fh then error(err or ("open failed: " .. path), 2) end
  local content = fh:read("*a")
  fh:close()
  return content
end

local function changelog_top_version(content)
  for line in content:gmatch("[^\n]+") do
    local version = line:match("^## %[([^%]]+)%]")
    if version then
      if version == "Unreleased" then
        error("CHANGELOG top heading is still [Unreleased]", 2)
      end
      return version
    end
  end
  error("no version heading in CHANGELOG", 2)
end

local changelog_version = changelog_top_version(read_file("CHANGELOG.md"))

_G.ngx = { now = function() return 0 end, ctx = {}, var = { request_id = "v" } }
_G.kong = setmetatable({}, { __index = function() return function() end end })
package.loaded["kong.plugins.waiting-room.helpers"] =
  setmetatable({}, { __index = function() return function() end end })
package.loaded["kong.plugins.waiting-room.background_coordinator"] =
  setmetatable({}, { __index = function() return function() end end })
package.loaded["kong.plugins.waiting-room.redis_access"] = function() end
package.loaded["kong.plugins.waiting-room.response"] =
  setmetatable({}, { __index = function() return function() end end })

local handler = assert(loadfile("kong/plugins/waiting-room/handler.lua"))()

assert_equal(handler.VERSION, changelog_version,
  "handler.VERSION vs CHANGELOG top release heading")