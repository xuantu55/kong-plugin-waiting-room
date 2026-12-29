-- What one node remembers of a queue: one string of 152 characters per queue in a shared dict, changed only under a file lock.
-- The rules of apply are Node.apply of sim/waiting-room/model.py, in the same order.
local ffi = require "ffi"

-- Names of our own bound to the real symbols: another module of Kong may declare the same functions in another way.
pcall(ffi.cdef, [[
  int wr_state_clock(int, int64_t *) __asm__("clock_gettime");
  int wr_state_flock(int, int) __asm__("flock");
  int wr_state_open(const char *, int, int) __asm__("open");
  int wr_state_close(int) __asm__("close");
]])
local C = ffi.C
local SEC, WAIT = 1000000, 0.2
local QUIET = 2 * SEC          -- Redis counts as there this long after the newest answered call was made
local GIVE_UP = 1700000        -- 1.5 s for the call plus 0.2 s for the lock: later, the number may be of a primary that is gone
local LOCK_EX, LOCK_NB, LOCK_UN = 2, 4, 8
local O_CREAT_CLOEXEC = 64 + 524288          -- read only is enough for flock, so a file of another user works too
local BUSY = "the lock of the state is busy: "
local BLANK = ("."):rep(22)    -- no generation yet; a dot is not a character of base64url, and not a space (readers split on spaces)
local FIELDS = { "serving", "tail", "late", "expired", "sent", "heard", "since", "answered" }

local ts = ffi.new("int64_t[2]")
local function monotonic()
  C.wr_state_clock(1, ts)
  return tonumber(ts[0]) * SEC + math.floor(tonumber(ts[1]) / 1000)
end

local state = {}
local Lock, S = {}, {}
Lock.__index, S.__index = Lock, S

function state.new_lock(path) return setmetatable({ path = path }, Lock) end

-- flock belongs to the open file description, which workers forked from one parent would share: each process opens its own.
-- The light threads of one worker share the descriptor and so never block each other, which is fine: nothing yields inside.
function Lock:open()
  local pid = ngx.worker.pid()
  if self.pid == pid then return self.fd end
  if self.fd then C.wr_state_close(self.fd); self.fd = nil end
  local fd = C.wr_state_open(self.path, O_CREAT_CLOEXEC, 420)
  if fd < 0 then return nil, ("cannot open the lock file %s (errno %d)"):format(self.path, ffi.errno()) end
  self.pid, self.fd = pid, fd
  return fd
end

-- Not a lock with an end in the dict: a worker that sleeps past the end and wakes up would write old numbers over new ones.
function Lock:run(fn, wait)
  local fd, err = self:open()
  if not fd then return false, err end
  local limit = monotonic() + wait * SEC
  while C.wr_state_flock(fd, LOCK_EX + LOCK_NB) ~= 0 do
    if monotonic() >= limit then return false, BUSY .. self.path end
    ngx.sleep(0.002)          -- gives the worker away; a spin would stop all its other requests
  end
  if wait > 0 and monotonic() > limit then    -- the worker was away or stopped past its limit; 0 is one try with no limit
    C.wr_state_flock(fd, LOCK_UN)
    return false, BUSY .. self.path
  end
  local ok, a, b = pcall(fn)
  C.wr_state_flock(fd, LOCK_UN)
  if not ok then return false, a end
  return true, a, b
end

function state.new(opts)
  return setmetatable({ dict = opts.dict, lock = opts.lock, clock = opts.clock or monotonic }, S)
end

local function key_of(q) return "state:" .. q.id end
local function gen_of(s) if s ~= BLANK then return s end end

local function load(v)
  local r = { gen = v:sub(1, 22), known = v:byte(23) - 48, recovering = v:byte(24) - 48 }
  for i, name in ipairs(FIELDS) do r[name] = tonumber(v:sub(9 + 16 * i, 24 + 16 * i)) end
  return r
end

local function blank()
  return { gen = BLANK, known = 0, recovering = 1, serving = 0, tail = 0, late = 0, expired = 0, sent = 0, heard = 0, since = 0, answered = 0 }
end

-- The only write of a step, and always of the same length, so that a full dict never throws out the old value.
local function save(dict, key, r, is_new)
  local v = ("%s%d%d" .. ("%016.0f"):rep(8)):format(r.gen, r.known, r.recovering, r.serving, r.tail, r.late, r.expired,
    r.sent, r.heard, r.since, r.answered)
  local ok, err
  if is_new then ok, err = dict:safe_add(key, v) else ok, err = dict:replace(key, v) end
  if not ok then return nil, "cannot write the state of the queue: " .. tostring(err) end
  return true
end

function S:begin(q)
  local key, dict, clock = key_of(q), self.dict, self.clock
  local ok, c, err = self.lock:run(function()
    local v = dict:get(key)
    local r = v and load(v) or blank()
    r.sent = r.sent + 1
    local made = clock()      -- read with the lock held, so the times follow the numbers
    local done, why = save(dict, key, r, not v)
    if not done then return nil, why end
    return { no = r.sent, made = made, gen = gen_of(r.gen), known = r.known, serving = r.serving, tail = r.tail,
             late = r.late, expired = r.expired }
  end, WAIT)
  if not ok then return nil, c end
  return c, err
end

function S:apply(q, sent, rep)
  local key, dict, clock = key_of(q), self.dict, self.clock
  local ok, used = self.lock:run(function()
    if clock() - sent.made > GIVE_UP then return false end
    local v = dict:get(key)
    if not v or type(rep[1]) ~= "string" or #rep[1] ~= 22 then return false end
    local r = load(v)
    local cur, known = gen_of(r.gen), rep[2] == 1 and 1 or 0
    -- Heard and answered count also when the reply is dropped below: Redis did answer.
    r.heard, r.answered = math.max(r.heard, sent.no), math.max(r.answered, sent.made)
    local after, used = sent.no > r.since, true       -- a call made after the news ran after it
    if rep[1] == cur then
      r.serving, r.tail = math.max(r.serving, rep[3]), math.max(r.tail, rep[4])
      r.late, r.expired = math.max(r.late, rep[5]), math.max(r.expired, rep[6])
      if rep[7] == 1 then r.recovering, r.since = 1, r.sent elseif after then r.recovering = 0 end
      r.known = math.max(r.known, known)
    elseif (known == 1 or r.known == 0) and after and sent.no == r.heard and sent.gen == cur then
      r.gen, r.known, r.recovering, r.since = rep[1], known, rep[7], r.sent
      r.serving, r.tail, r.late, r.expired = rep[3], rep[4], rep[5], rep[6]
    else
      used = false
    end
    return save(dict, key, r) and used
  end, WAIT)
  return ok and used == true
end

function S:get(q)
  local v, now = self.dict:get(key_of(q)), self.clock()
  if not v then
    return { known = false, serving = 0, tail = 0, late = 0, expired = 0, recovering = true, redis_ok = false, can_take = false }
  end
  local r = load(v)
  local up = r.heard > 0 and now - r.answered <= QUIET
  return { gen = gen_of(r.gen), known = r.known == 1, serving = r.serving, tail = r.tail, late = r.late, expired = r.expired,
           recovering = r.recovering == 1, redis_ok = up, can_take = up and r.recovering == 0,
           age = r.heard > 0 and (now - r.answered) / SEC or nil }
end

return state
