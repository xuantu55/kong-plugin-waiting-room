-- Decision table and late-entry slots. Pure: no Kong, Redis, or clock reads.
local JITTER = 0.5
local LATE_HOLD = 10
local AFTER_CAP = 8
local PAUSE_AFTER_LO = 7
local PAUSE_AFTER_SPAN = 1.5
local MIN_AFTER = 0.5
local TWO32 = 4294967296

local function slot_hash(n, k)
  local b = ngx.md5_bin(string.format("%d:%d", n, k))
  return ((b:byte(1) * 256 + b:byte(2)) * 256 + b:byte(3)) * 256 + b:byte(4)
end

local function poll_after(pos, rate, random)
  local wait = rate > 0 and pos / rate or math.huge
  local r = random()
  if wait > AFTER_CAP then return PAUSE_AFTER_LO + r * PAUSE_AFTER_SPAN end
  return math.max(wait, MIN_AFTER) + r * JITTER
end

local decide = {}

function decide.slot(n, now, W)
  local k = math.floor(now / W)
  while true do
    local t = (k + slot_hash(n, k) / TWO32) * W
    if t >= now then return t end
    k = k + 1
  end
end

function decide.run(view, ticket, q, now, random)
  if not view.gen then return { status = "unknown", after = 1 } end
  if ticket.g ~= view.gen then
    return view.recovering and { status = "unknown", after = 1 } or { status = "expired" }
  end
  local nb = ticket.nb
  if nb then
    if now < nb then
      local gap = nb - now
      return { status = "waiting", position = 0, eta = gap, after = gap, nb = nb }
    end
    if now <= nb + LATE_HOLD then return { status = "admitted", from = nb } end
    return { status = "expired" }
  end
  local n = ticket.n
  if n <= view.expired then return { status = "expired" } end
  if n <= view.late then
    nb = decide.slot(n, now, q.claim_window)
    local gap = nb - now
    return { status = "waiting", position = 0, eta = gap, after = gap, nb = nb }
  end
  if n <= view.serving then return { status = "admitted", from = now } end
  local pos = n - view.serving
  local rate = q.admit_rate
  local eta = rate > 0 and view.redis_ok and pos / rate or nil
  if eta == math.huge then eta = nil end -- a rate near zero; JSON has no such number
  return {
    status = "waiting", position = pos,
    eta = eta,
    after = poll_after(pos, rate, random),
  }
end

return decide
