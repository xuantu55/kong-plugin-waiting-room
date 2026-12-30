-- The plugin configs of a node, turned into its list of queues.
-- Plugins with one queue name on one place in Redis share one queue.
local to_hex = require("resty.string").to_hex
local null = ngx.null

-- The numbers that every plugin of a queue should agree on.
local SHARED = { "admit_rate", "claim_window", "max_queue", "ticket_ttl" }

local function value(v, default)
  if v == nil or v == null then return default end
  return v
end

-- Sorted, so that nodes with the same list in another order find the same queue.
local function addresses(nodes)
  local list = {}
  for i, n in ipairs(nodes) do list[i] = n.host .. ":" .. n.port end
  table.sort(list)
  return table.concat(list, ",")
end

-- Where the queue lives. How to log in and how to connect are left out: a new password must not start a new queue.
local function place(r)
  local at
  if r.mode == "cluster" then at = addresses(r.cluster_nodes)
  elseif r.mode == "sentinel" then at = r.sentinel_master .. "\0" .. addresses(r.sentinel_nodes)
  else at = r.host .. ":" .. value(r.port, 6379) end
  return table.concat({ r.mode, at, ("%.0f"):format(value(r.database, 0) + 0), value(r.key_prefix, "waiting-room") }, "\0")
end

local function id_of(c) return to_hex(ngx.sha1_bin(c.queue .. "\0" .. place(c.redis))):sub(1, 12) end

local _M = {}

function _M.build(configs)
  local sorted = {}
  for _, c in ipairs(configs or {}) do
    if c.role == "queue_endpoint" then sorted[#sorted + 1] = c end
  end
  -- The smallest plugin id gives the numbers, so every worker and node picks the same ones.
  table.sort(sorted, function(a, b) return a.__plugin_id < b.__plugin_id end)

  local list, by_plugin, by_id, by_name = {}, {}, {}, {}
  for _, c in ipairs(sorted) do
    local id = id_of(c)
    local q = by_id[id]
    if not q then
      q = { id = id, name = c.queue, key = value(c.redis.key_prefix, "waiting-room") .. ":{wr:" .. c.queue .. "}",
        redis = c.redis, conflict = false, enforce = false } -- the very table of the config: Kong renews secrets in place
      for _, f in ipairs(SHARED) do q[f] = c[f] end
      -- One name on two Redis: their metrics share a label, so both are told.
      local other = by_name[c.queue]
      if other then other.conflict, q.conflict = true, true end
      by_id[id], by_name[c.queue], list[#list + 1] = q, q, q
    end
    for _, f in ipairs(SHARED) do
      if q[f] ~= c[f] then q.conflict = true end
    end
    q.enforce = q.enforce or c.enforce == true -- one plugin that enforces is enough for people to wait
    by_plugin[c.__plugin_id] = q
  end
  return { list = list, by_plugin = by_plugin }
end

-- The queue of a request. It may still hold the config from before a change: then its plugin is gone, or is one of another queue
-- by now, and it must not take a number there. Its own queue may be here all the same, under another plugin.
function _M.of(built, conf)
  local q = built.by_plugin[conf.__plugin_id]
  if q and q.name == conf.queue then return q end
  local id = id_of(conf)
  for _, other in ipairs(built.list) do
    if other.id == id then return other end
  end
end

return _M
