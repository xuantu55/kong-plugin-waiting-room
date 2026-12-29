-- The contract between the modules and the list of files in the rockspec.
local T = require "t"
local it, eq = T.it, T.eq
local ROOT, PREFIX = "/w/", "kong.plugins.waiting-room."
local DIR = ROOT .. "kong/plugins/waiting-room"
-- module -> functions of the module itself. Modules without a line here only have to load.
local MODULES = {
  schema = {}, queues = { "build" }, identity = { "get", "sub" }, token = { "sign_ticket", "sign_pass", "check", "appointment" },
  decide = { "slot", "run" }, redis = { "eval" }, script = {}, state = { "new_lock", "new" }, users = { "new" },
  batch = { "new" }, sync = {}, metrics = {}, response = {}, queue_endpoint = {}, pass_check = {}, handler = {},
}
local function functions(object, names, what)
  for _, name in ipairs(names) do eq(type(object[name]), "function", what .. "." .. name) end
end
local function rockspec()
  local f = assert(io.popen("ls " .. ROOT .. "kong-plugin-waiting-room-*.rockspec")); local path, second = f:read("*l"), f:read("*l"); f:close()
  assert(path and not second, "exactly one rockspec")
  local env = {}; assert(pcall(setfenv(assert(loadfile(path)), env))); return env, path
end

it("T0.1 every module loads and has the functions of the contract", function()
  local missing, names = {}, {}
  for name in pairs(MODULES) do names[#names + 1] = name end
  -- The schema last: it brings in the tools of Kong, which must still load after everything of ours.
  table.sort(names, function(a, b) if (a == "schema") ~= (b == "schema") then return b == "schema" end return a < b end)
  for _, name in ipairs(names) do
    local ok, err = pcall(require, PREFIX .. name)
    if not ok then missing[#missing + 1] = name .. ": " .. tostring(err):match("^[^\n]*") end
  end
  table.sort(missing); eq(missing, {}, "modules that do not load")
  for name, names in pairs(MODULES) do
    local m = require(PREFIX .. name); eq(type(m), "table", name); functions(m, names, name)
  end
  eq(type(require(PREFIX .. "script").source), "string", "script.source")
  local state, dict = require(PREFIX .. "state"), ngx.shared.kong_waiting_room
  local lock = state.new_lock("/tmp/contract.lock"); functions(lock, { "run" }, "lock")
  functions(state.new({ dict = dict, lock = lock, clock = ngx.now }), { "begin", "apply", "get" }, "S")
  functions(require(PREFIX .. "users").new({ dict = dict }), { "find", "save", "renew", "mark", "unmark" }, "users")
  local handler = require(PREFIX .. "handler")
  eq(handler.PRIORITY, 900); eq((handler.VERSION:gsub("%-rc%.", "rc")) .. "-1", rockspec().version, "VERSION and the rockspec, which cannot hold a dash")
end)
it("T0.2 the rockspec lists exactly the files of the plugin", function()
  local listed, there = {}, {}
  for module, path in pairs(rockspec().build.modules) do
    eq(module, (path:gsub("%.lua$", ""):gsub("/", ".")), "module name of " .. path); listed[path] = true
  end
  local f = assert(io.popen("cd " .. ROOT .. " && find kong/plugins/waiting-room -name '*.lua'"))
  for path in f:lines() do there[path] = true end
  f:close(); eq(there, listed, "files")
end)
it("T0.3 the rockspec and the contract name the same modules", function()
  local env, path = rockspec(); local listed, want = {}, {}
  for module in pairs(env.build.modules) do listed[module] = true end
  for name in pairs(MODULES) do want[PREFIX .. name] = true end
  eq(listed, want); eq(path:match("([^/]+)%.rockspec$"), env.package .. "-" .. env.version, "file name")
  eq(env.source.tag, "v" .. require(PREFIX .. "handler").VERSION, "tag")
end)
T.done()
