-- Smallest test helper: it(name, fn), eq, near, done.
-- A name starts with an id, such as "T3.1 ...". Ids listed in pending.txt are not run, only printed.
local T, bad, n, waiting = {}, 0, 0, 0
local pending = {}
do
  local dir = debug.getinfo(1, "S").source:match("^@(.*)t%.lua$") or ""
  local f = not os.getenv("WR_RUN_PENDING") and io.open(dir .. "pending.txt")
  if f then
    for line in f:lines() do local id = line:match("^(T%d+%.%d+)"); if id then pending[id] = true end end
    f:close()
  end
end
local function show(v)
  if type(v) == "number" then return ("%.17g"):format(v) end
  if type(v) ~= "table" then return type(v) == "string" and ("%q"):format(v) or tostring(v) end
  local o = {}
  for k, x in pairs(v) do o[#o + 1] = show(k) .. "=" .. show(x) end
  table.sort(o)
  return "{" .. table.concat(o, ",") .. "}"
end
-- Compares the values, not their text: tostring keeps only 14 digits of a number.
local function same(a, b)
  if type(a) ~= type(b) then return false end
  if type(a) ~= "table" then return a == b end
  for k, x in pairs(a) do if not same(x, b[k]) then return false end end
  for k in pairs(b) do if a[k] == nil then return false end end
  return true
end
function T.eq(got, want, what)
  if not same(got, want) then
    error((what or "value") .. ": got " .. show(got) .. ", want " .. show(want), 2)
  end
end
function T.near(got, want, eps, what)
  if type(got) ~= "number" or not (math.abs(got - want) <= eps) then
    error((what or "value") .. ": got " .. tostring(got) .. ", want ~" .. want, 2)
  end
end
function T.it(name, fn)
  if pending[name:match("^T%d+%.%d+") or ""] then waiting = waiting + 1; print("pend " .. name); return end
  n = n + 1
  local ok, err = xpcall(fn, debug.traceback)
  if not ok then bad = bad + 1; print("FAIL " .. name .. "\n" .. tostring(err)) else print("ok   " .. name) end
end
function T.done()
  print(n .. " cases, " .. bad .. " failed, " .. waiting .. " pending")
  os.exit(bad == 0 and n + waiting > 0 and 0 or 1)
end
return T
