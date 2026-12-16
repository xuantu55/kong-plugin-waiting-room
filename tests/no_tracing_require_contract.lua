-- Production plugin Lua must not require the removed tracing wrapper.

local function assert_true(value, message)
  if not value then error(message or "expected true", 2) end
end

local TRACING_REQUIRE = 'require%s+"kong%.plugins%.waiting%-room%.tracing"'
local TRACING_REQUIRE_ALT = "require%s+'kong%.plugins%.waiting%-room%.tracing'"

local function scan_lua_files(dir, base)
  base = base or ""
  local p = io.popen('find "' .. dir .. '" -name "*.lua" 2>/dev/null')
  if not p then error("find failed for " .. dir, 2) end
  local paths = {}
  for line in p:lines() do
  paths[#paths + 1] = line
  end
  p:close()
  return paths
end

-- Repo root: all .lua except tests/fixtures (vendored snapshots) and scripts/bench.
local excludes_prefix = {
  "tests/no_tracing_require_contract.lua", -- this guard names the module
  "tests/fixtures/",
  "scripts/bench/",
}

local function excluded(path)
  for _, prefix in ipairs(excludes_prefix) do
    if path:find("^" .. prefix, 1) then return true end
  end
  if path:find("^tests/support/", 1) then return false end
  if path:find("^tests/", 1) then return false end
  if path:find("^rig/", 1) then return false end
  if path:find("^kong/plugins/waiting%-room/vendor/", 1) then return false end
  if path:find("^scripts/", 1) then return true end
  return false
end

local function list_plugin_lua()
  local p = io.popen('find . -name "*.lua" -not -path "./.git/*" 2>/dev/null')
  if not p then error("find failed", 2) end
  local paths = {}
  for line in p:lines() do
    local rel = line:gsub("^%./", "")
    if not excluded(rel) then
      paths[#paths + 1] = rel
    end
  end
  p:close()
  table.sort(paths)
  return paths
end

for _, path in ipairs(list_plugin_lua()) do
  local fh = io.open(path, "r")
  if fh then
    local content = fh:read("*a")
    fh:close()
    -- Any mention of the module name (call form, parentheses, either quote).
    assert_true(not content:find("waiting-room" .. ".tracing", 1, true)
      and not content:match(TRACING_REQUIRE) and not content:match(TRACING_REQUIRE_ALT),
      path .. " must not require kong.plugins.waiting-room.tracing")
  end
end

assert_true(not io.open("kong/plugins/waiting-room/tracing.lua", "r"),
  "tracing.lua must be removed from the plugin tree")