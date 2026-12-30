-- What one node remembers of a queue: one string of 152 characters per queue in a shared dict, changed only under a file lock.
-- The rules of apply are Node.apply of sim/waiting-room/model.py, in the same order.
local ffi = require "ffi"

-- Names of our own bound to the real symbols: another module of Kong may declare the same functions in another way.
pcall(ffi.cdef, [[
  int wr_state_clock(int, int64_t *) __asm__("clock_gettime");
  int wr_state_flock(int, int) __asm__("flock");
  int wr_state_open(const char *, int, int) __asm__("open");
  int wr_state_close(int) __asm__("close");
  int wr_state_chmod(int, int) __asm__("fchmod");
]])
local C = ffi.C
local SEC = 1000000
local WAIT = 0.2 * SEC         -- longest wait for the lock before a call
local QUIET = 2 * SEC          -- Redis counts as there this long after the newest answered call was made
local GIVE_UP = 1700000        -- 1.5 s for the call plus 0.2 s for the lock: later, the number may be of a primary that is gone
local LOCK_SH, LOCK_EX, LOCK_NB, LOCK_UN = 1, 2, 4, 8
-- Lock files of a node. With one for all queues, 32 workers that served 100 queues gave up waiting for it 2,000 times in 10 s:
-- on a busy machine a worker often loses its CPU with the lock in its hands.
local GROUPS = 32
local O_EXCL = 128
-- O_CLOEXEC + O_NONBLOCK: a pipe that somebody has put in the place of a lock file would stop the worker in open(), with no end.
local O_LOCK = 524288 + 2048                    -- read only is enough for flock, so a file of another user works too
local O_CREAT = 64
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

-- For the master. When root starts Kong with a prefix of its own, the workers are of another user and can make no file there.
-- Only new files (O_EXCL): root must not follow a link that a worker has put there, nor change a file it did not make.
-- An error is not told here: the worker that cannot open a file says which one.
function state.make_files(path)
  for i = -1, GROUPS - 1 do
    local fd = C.wr_state_open(path .. (i < 0 and "" or "." .. i), O_LOCK + O_CREAT + O_EXCL, 420)
    if fd >= 0 then
      C.wr_state_chmod(fd, 420)        -- whatever the umask of root took away
      C.wr_state_close(fd)
    end
  end
end

-- flock belongs to the open file description, which workers forked from one parent would share: each process opens its own.
-- The light threads of one worker share the descriptor and so never block each other, which is fine: nothing yields inside.
function Lock:open(suffix)
  local pid = ngx.worker.pid()
  if self.pid ~= pid then
    for _, fd in pairs(self.fds or {}) do C.wr_state_close(fd) end
    self.pid, self.fds = pid, {}
  end
  if self.fds[suffix] then return self.fds[suffix] end
  local path = self.path .. suffix
  -- First without O_CREAT: in a folder with the sticky bit Linux refuses that for a file of another user, here of root.
  local fd = C.wr_state_open(path, O_LOCK, 0)
  if fd < 0 then fd = C.wr_state_open(path, O_LOCK + O_CREAT, 420) end
  if fd < 0 then return nil, ("cannot open the lock file %s (errno %d)"):format(path, ffi.errno()) end
  self.fds[suffix] = fd
  return fd
end

-- Two files: the one of the group of the queue, and the one without a suffix, which our workers share. Up to 2.0.0-rc.5 a worker
-- locks only that one, for itself alone, and during a `kong reload` to or from such a version both kinds work on the same dict.
local function try(all, fd)
  if C.wr_state_flock(all, LOCK_SH + LOCK_NB) ~= 0 then return false end
  if C.wr_state_flock(fd, LOCK_EX + LOCK_NB) == 0 then return true end
  C.wr_state_flock(all, LOCK_UN)
  return false
end

local function free(all, fd)
  C.wr_state_flock(fd, LOCK_UN)
  C.wr_state_flock(all, LOCK_UN)
end

-- Not a lock with an end in the dict: a worker that sleeps past the end and wakes up would write old numbers over new ones.
-- Runs fn with the lock of queue `id`, if it gets that by `limit`, a time of `clock`. Tries at least once.
function Lock:run(fn, limit, id, clock)
  local all, err = self:open("")
  if not all then return false, err end
  local fd
  fd, err = self:open("." .. ngx.crc32_short(id) % GROUPS)
  if not fd then return false, err end
  while not try(all, fd) do
    if clock() >= limit then return false, BUSY .. self.path end
    ngx.sleep(0.002)          -- gives the worker away; a spin would stop all its other requests
  end
  local ok, in_time, a, b = pcall(function()
    if clock() > limit then return false end  -- the worker was away or stopped past its limit
    return true, fn()
  end)
  free(all, fd)
  if not ok then return false, in_time end
  if not in_time then return false, BUSY .. self.path end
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
  end, clock() + WAIT, q.id, clock)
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
  end, sent.made + GIVE_UP, q.id, clock)      -- to the last moment: a reply that is not written down loses its numbers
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
