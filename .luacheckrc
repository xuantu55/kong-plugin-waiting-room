std = "luajit"

globals = {
  "kong",
  "ngx",
}

read_globals = {
  "unpack",
  table = { fields = { "unpack" } }, -- `table.unpack or unpack` fallback (LuaJIT 5.2 compat)
}

ignore = {
  "211", -- unused variable
  "212", -- unused argument
  "213", -- unused loop variable
  "421", -- shadowing local
  "431", -- shadowing upvalue
  "631", -- line length
}

exclude_files = {
  -- Vendored upstream code (kong-redis-cluster 1.8.0 + patches): kept close to upstream, not linted.
  "kong/plugins/waiting-room/vendor/**",
}

-- Known dead store kept to avoid a runtime change in 1.0.0-rc.1 (resumed = false before falling through).
files["kong/plugins/waiting-room/redis_access.lua"] = { ignore = { "311" } }

-- Tests and the rig driver use fakes: globals set for the test, stubbed math.random, values kept for readability.
files["tests/**"] = { allow_defined_top = true, ignore = { "111", "112", "113", "122", "131", "211", "231", "241", "311", "314" } }
files["rig/integration/lua/**"] = { ignore = { "311", "314", "241" } }
