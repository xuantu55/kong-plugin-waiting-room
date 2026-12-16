-- Modified from kong-redis-cluster 1.8.0 (https://github.com/Kong/resty-redis-cluster, tag 1.8.0),
-- Apache License 2.0 (see ../LICENSE). This file has been changed from the upstream original;
-- see ../README.md ("Changes against upstream 1.8.0") for the list of changes.
local redis = require "resty.redis"
local resty_lock = require "resty.lock"
local xmodem = require "kong.plugins.waiting-room.vendor.resty.xmodem"
local new_tab = require "table.new"
local digest = require "resty.openssl.digest"
local resty_string = require "resty.string"
local setmetatable = setmetatable
local tostring = tostring
local string = string
local type = type
local table = table
local ngx = ngx
local math = math
local rawget = rawget
local pairs = pairs
local unpack = unpack
local ipairs = ipairs
local tonumber = tonumber
local string_sub = string.sub
local table_insert = table.insert
local table_concat = table.concat
local string_find = string.find
local redis_crc = xmodem.redis_crc

local re_match = ngx.re.match
local ngx_log = ngx.log
local NGX_ERR = ngx.ERR
local NGX_WARN = ngx.WARN
local NGX_NOTICE = ngx.NOTICE
local NGX_INFO = ngx.INFO
local NGX_DEBUG = ngx.DEBUG

-- cluster's key space is split into 16384 slots
local REDIS_SLOTS_TOTAL = 16384

local DEFAULT_SHARED_DICT_NAME = "redis_cluster_slot_locks"
local DEFAULT_REFRESH_DICT_NAME = "refresh_lock"
local DEFAULT_MAX_REDIRECTION = 5
local DEFAULT_MAX_CONNECTION_ATTEMPTS = 3
local DEFAULT_KEEPALIVE_TIMEOUT = 55000
local DEFAULT_KEEPALIVE_CONS = 1000
local DEFAULT_CONNECTION_TIMEOUT = 1000
local DEFAULT_SEND_TIMEOUT = 1000
local DEFAULT_READ_TIMEOUT = 1000
-- The walk over the address list is bounded by a hard deadline: one refresh
-- of the slot map cannot hold its caller longer than this many milliseconds
-- (see `walk` below). A Redis 7 cluster that announces hostnames lists an IP
-- and a hostname per node, so a six node cluster has twelve addresses.
local DEFAULT_MAX_CONNECTION_TIMEOUT = 10000

-- waiting-room patch (e): walk starts of one cluster name are at least this
-- many seconds apart, whatever the reason.
local WALK_GAP = 0.25
-- A walk that installs no different map is a miss: the next walk waits
-- BACKOFF_BASE * 2^(misses-1) seconds, at most BACKOFF_MAX, times a random
-- factor between 0.5 and 1.
local BACKOFF_BASE = 0.1
local BACKOFF_MAX = 1
-- A node that failed within this window goes to the end of a walk.
local NODE_FAIL_WINDOW = 5
local LIMITED = "slot refresh limited"
local WALK_DEADLINE = "walk deadline"

-- Evidence against the current map: a candidate of the same epoch with another
-- signature replaces the map. After `hint` and `background` the map is kept.
local EVIDENCE = { moved = true, conn = true, cluster = true, ask = true, map = true }

local random = math.random

local LEFT_BRACKET = "{"
local RIGHT_BRACKET = "}"

local _M = {}
local mt = { __index = _M }

-- waiting-room patch (e): every worker owns its slot maps. The module state
-- is per worker and per cluster name:
--   maps[name]       one table M = { slots, serv_list, masters, with_host,
--                    host_ip, sig, epoch }, built completely and stored with
--                    one assignment, never changed afterwards (M.epoch may be
--                    raised; routing does not read it). A command takes the
--                    reference once and routes with that map to its end.
--   seen_hint[name]  the hint value this worker has acted on.
--   walks[name]      { inflight, started_at, last_start, backoff_until,
--                    misses, seq, err }: single-flight and the limiter.
-- The lock dict (config.dict_name) holds one counter for each cluster,
-- `rediscluster:slot_hint:<name>`, changed only with incr: it means "someone
-- saw a change, fetch on your next use" and carries no content. A worker
-- accepts a fetched map only against its own map.
local maps = {}
local seen_hint = {}
local walks = {}
-- Epoch reset across walks (patch (e), 4c): { sig, base_sig, base_epoch } per
-- cluster name: the sig of the best lower-epoch candidate an evidence walk ended
-- on without installing it, and the installed map it was written against. Used
-- only while that map is still installed. Cleared by any install, by any node
-- that reports an epoch >= M's, and by any evidence walk that does not end on a
-- lower sig it remembers (a walk without a candidate included).
local lower_seen = {}
-- "ip:port" -> time of the last failure of that node, per cluster name.
local node_failed_at = {}
-- Node that answered this worker's last accepted fetch, per cluster name.
local last_good = {}

local function gen_dict(self)
    local shared = ngx.shared
    return shared and shared[self.config.dict_name or DEFAULT_SHARED_DICT_NAME]
end

local function hint_key(name)
    return "rediscluster:slot_hint:" .. name
end

-- Keys of the record protocol of earlier versions. Nothing reads them any
-- more; a changed install deletes them so that code rolled back later cannot
-- adopt a record that went stale.
local function remove_legacy_keys(dict, name)
    dict:delete("rediscluster:slot_map:" .. name)
    dict:delete("rediscluster:slot_gen:" .. name)
end

local function now_s()
    ngx.update_time()
    return ngx.now()
end

local function addr_of(ip, port)
    return tostring(ip) .. ":" .. tostring(port)
end
local function note_node_failed(self, ip, port)
    if ip == nil then
        return
    end
    local name = self.config.name
    local failed = node_failed_at[name]
    if not failed then
        failed = {}
        node_failed_at[name] = failed
    end
    failed[addr_of(ip, port)] = ngx.now()
end
local cmds_for_all_master = {
    ["flushall"] = true,
    ["flushdb"] = true
}

local cluster_invalid_cmds = {
    ["config"] = true,
    ["shutdown"] = true
}

-- Commands that take more than one key. `keys` says where the keys are in the
-- argument list. A command with `split = true` sends one part for each slot and
-- combines the parts. A command with `split = false` is sent unchanged when all
-- keys are in one slot, and returns an error when the keys span slots.
local multi_key_cmds = {
    mget    = { keys = "all",     split = true,  combine = "array" },
    del     = { keys = "all",     split = true,  combine = "sum"   },
    unlink  = { keys = "all",     split = true,  combine = "sum"   },
    exists  = { keys = "all",     split = true,  combine = "sum"   },
    touch   = { keys = "all",     split = true,  combine = "sum"   },

    mset     = { keys = "stride2", split = false },
    msetnx   = { keys = "stride2", split = false },
    sinter   = { keys = "all",     split = false },
    sunion   = { keys = "all",     split = false },
    sdiff    = { keys = "all",     split = false },
    pfcount  = { keys = "all",     split = false },
    rename   = { keys = "all",     split = false, args = 2 },
    renamenx = { keys = "all",     split = false, args = 2 },
    smove    = { keys = "first2",  split = false, args = 3 },
}


-- Use the same text for a key and for its slot. resty.redis converts a
-- non-string argument with tostring() before it sends the argument.
local function normalize_key(arg)
    if type(arg) == "string" then
        return arg
    end

    return tostring(arg)
end


local CACHED_SHA256


local function hash_password(password)
  if not password or password == "" then
    return ""
  end

  local sha256, err
  if CACHED_SHA256 then
    sha256 = CACHED_SHA256

  else
    sha256, err = digest.new("sha256")
    if not sha256 then
      return nil, err
    end
    CACHED_SHA256 = sha256
  end

  local hash
  hash, err = sha256:final(password)
  if not hash then
    CACHED_SHA256 = nil
    return nil, err
  end

  local ok
  ok, err = sha256:reset()
  if not ok then
    CACHED_SHA256 = nil
    return nil, err
  end

  return resty_string.to_hex(hash)
end


local function set_base_pool_name(conf)
  if not conf.connect_opts then
    conf.connect_opts = {}
  end

  local opts = conf.connect_opts
  local base_pool
  if type(opts.pool) == "string" then
    base_pool = opts.pool

  else
    -- `check_auth` sends a field only when it is a string. A `nil` or an `ngx.null`
    -- password must not reach the hash, and a non-string field must not be concatenated.
    local auth = type(conf.auth) == "string" and conf.auth or nil
    local password = type(conf.password) == "string" and conf.password or nil
    local username = type(conf.username) == "string" and conf.username or nil
    local server_name = type(opts.server_name) == "string" and opts.server_name or nil

    local uses_auth = auth ~= nil
    local secret = uses_auth and auth or password

    local hashed_secret, err = hash_password(secret)
    if not hashed_secret then
      ngx_log(NGX_ERR, "failed to hash the credential: ", err)
      return nil, err
    end

    base_pool = tostring(opts.ssl)
                .. ":" .. tostring(opts.ssl_verify)
                .. ":" .. (server_name or "")
                .. ":" .. (uses_auth and "" or (username or ""))
                .. ":" .. hashed_secret

  end
  conf.base_pool = base_pool

  return true
end


-- Rebuild the pool name from the current credentials. The caller owns the name when it
-- sets `connect_opts.pool`, so leave that name alone.
local function refresh_base_pool_name(conf, user_pool)
    if user_pool then
        return true
    end

    return set_base_pool_name(conf)
end


-- Connect to a node with the pool name for that node. Copy the caller options, because
-- `sock:connect` yields for a new connection: another coroutine can read the caller
-- table while this call waits.
local function connect_with_pool(redis_client, ip, port, config)
    local connect_opts = new_tab(0, 8)
    local opts = config.connect_opts
    if opts then
        for key, value in pairs(opts) do
            connect_opts[key] = value
        end
    end

    connect_opts.pool = (ip or "") .. ":" .. tostring(port or "") .. ":" .. config.base_pool

    -- Remember which credentials produced this pool name. The credentials can change
    -- while `connect` waits on the network.
    redis_client.pool_base = config.base_pool

    return redis_client:connect(ip, port, connect_opts)
end


-- According to the Redis documentation, the hash tag is found only if the '{' and '}'
-- are exist in the key, or it should use the whole key to calculate the slot.
-- See: https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/#hash-tags
--
-- For the Redis hash slot implemetation, see: https://github.com/redis/redis/blob/8a05f0092b0e291498b8fdb8dd93355467ceab25/src/cluster.c#L30-L49
local function parse_key(key_str)
    local left_index = string_find(key_str, LEFT_BRACKET, 1, true)
    if not left_index then
        return key_str
    end

    local right_index = string_find(key_str, RIGHT_BRACKET, left_index + 1, true)
    if right_index and right_index > left_index + 1 then
        return key_str:sub(left_index + 1, right_index - 1)
    end
    return key_str
end
-- export for testing
_M.parse_key = parse_key


local function redis_slot(str)
    return redis_crc(parse_key(str))
end


local function release_connection(red, config)
    -- The pool name covers the credential, so it changes when the caller replaces one.
    -- A refresh in another coroutine can change the name while this connection waits on
    -- the network. Do not pool a connection from the previous generation.
    if rawget(red, "pool_base") ~= config.base_pool then
        red:close()
        return
    end

    local ok,err = red:set_keepalive(config.keepalive_timeout
            or DEFAULT_KEEPALIVE_TIMEOUT, config.keepalive_cons or DEFAULT_KEEPALIVE_CONS)
    if not ok then
        ngx_log(NGX_ERR, "set keepalive failed: ", err)
    end
end


local check_auth
do
    local function check_reused(redis_client)
        local count, err = redis_client:get_reused_times()
        if err then
            return nil, "failed to get reused count: " .. tostring(err)
        end

        if count > 0 then
            return true, nil -- reusing the connection, so already authenticated
        else
            return nil, nil -- new connection
        end
    end

    check_auth = function(self, redis_client)
        if not redis_client then
            return nil, "redis_client can not be nil"
        end

        -- redis < 6.0
        if type(self.config.auth) == "string" then
            if self.config.force_auth ~= true then
                local ok, err = check_reused(redis_client)
                if err then
                    return nil, err
                end
                if ok then
                    return true, nil
                end
            end

            return redis_client:auth(self.config.auth)

        -- redis 6.x adds support for username+password combination
        elseif type(self.config.password) == "string" then
            if self.config.force_auth ~= true then
                local ok, err = check_reused(redis_client)
                if err then
                    return nil, err
                end
                if ok then
                    return true, nil
                end
            end

            if type(self.config.username) == "string" then
                return redis_client:auth(self.config.username, self.config.password)

            else
                return redis_client:auth(self.config.password)
            end

        else
            return true, nil
        end
    end
end


local function check_status(self, redis_client)
    if not redis_client then
        return nil, "redis_client can not be nil"
    end

    local info, err = redis_client:cluster("info")
    if err then
        return nil, "failed to fetch cluster info: " .. err
    end

    local state
    state, err = re_match(info, "cluster_state:([a-zA-Z]+)\r\n", "jo")
    if err then
        return nil, "PCRE regular expression error: " .. err
    end
    if not state then
        return nil, "failed to match cluster state"
    end

    -- patch (e): the epoch orders slot maps; a node in state fail still reports
    -- one, and the walk counts it (a rebuilt cluster is not told by lower epochs
    -- while a node reports a higher one)
    local epoch = tonumber(info:match("cluster_current_epoch:(%d+)")) or 0
    if state[1] == "fail" then
        return nil, "cluster state: fail", epoch
    end
    if state[1] == "ok" then
        return true, nil, epoch
    end
end


-- retrieve only the major.minor from a redis INFO server payload; the patch
-- component is optional since some managed Redis services report versions as
-- x.y rather than x.y.z (FTI-7672: AWS ElastiCache Serverless Valkey reports x.y)
local function parse_redis_version(server_info)
    local version, err = re_match(server_info, [[redis_version:(\d+\.\d+)(?:\.\d+)?.*?\r\n]], "jo")
    if err then
        return nil, "PCRE regular expression error: " .. err
    end
    if not version then
        return nil, "failed to match version info"
    end
    return version[1]
end
-- export for testing
_M.parse_redis_version = parse_redis_version


local function check_version(self, redis_client)
    if not redis_client then
        return nil, "redis_client can not be nil"
    end

    local server_info, err = redis_client:info("server")
    if err then
        return nil, "failed to fetch server info: " .. err
    end

    local version
    version, err = parse_redis_version(server_info)
    if not version then
        return nil, err
    end

    ngx_log(NGX_INFO, "redis version: ", version)
    if tonumber(version) >= 9.0 then
        ngx_log(NGX_WARN, "redis version 9.x or above detected, comptability not guaranteed")
    end

    return true, nil
end

-- Signature of a CLUSTER SLOTS reply: md5 over the sorted list of ranges; each
-- range is `start-end=` followed by every node of the range, the master
-- first, the replicas sorted, as `host:port@ip`. It covers everything routing
-- reads: host, port, the IP a Redis 7 hostname cluster announces, and the
-- replicas (used with `enable_slave_read`). Returns nil and a reason for a
-- reply that cannot be a routing table: no range, a range without a master or
-- outside the slot space, a node without host and port.
local function slots_signature(slots_data)
    if type(slots_data) ~= "table" or #slots_data == 0 then
        return nil, "no slot range"
    end
    local parts = {}
    for i = 1, #slots_data do
        local range = slots_data[i]
        if type(range) ~= "table" or type(range[1]) ~= "number" or type(range[2]) ~= "number"
           or range[1] < 0 or range[2] < range[1] or range[2] >= REDIS_SLOTS_TOTAL then
            return nil, "malformed slot range " .. i
        end
        if #range < 3 then
            return nil, "slot range " .. i .. " has no master"
        end
        local listed = {}
        for j = 3, #range do
            local info = range[j]
            if type(info) ~= "table" or info[1] == nil or info[2] == nil then
                return nil, "malformed node in slot range " .. i
            end
            local ip_tab = info[4]
            local ip = type(ip_tab) == "table" and ip_tab[2]
            listed[#listed + 1] = tostring(info[1]) .. ":" .. tostring(info[2])
                .. (ip and "@" .. tostring(ip) or "")
        end
        local master = table.remove(listed, 1)
        table.sort(listed)
        parts[#parts + 1] = tostring(range[1]) .. "-" .. tostring(range[2]) .. "=" .. master
            .. (#listed > 0 and "," .. table_concat(listed, ",") or "")
    end
    table.sort(parts)
    local sig = table_concat(parts, ";")
    local md5 = ngx.md5
    if md5 then
        sig = md5(sig)
    end
    return sig
end


-- patch (e): network part of upstream parse_slots. Returns a candidate
-- { epoch, sig, slots, source } and installs nothing.
local function fetch_candidate(redis_client, ip, port, epoch)
    local slots_data, err = redis_client:cluster("slots")
    if not slots_data then
        return nil, "failed to fetch slots: " .. tostring(err)
    end
    if type(slots_data) ~= "table" then
        return nil, "failed to fetch slots: unexpected reply"
    end

    local sig, sig_err = slots_signature(slots_data)
    if not sig then
        return nil, "failed to fetch slots: " .. addr_of(ip, port) .. " sent an unusable reply: " .. sig_err
    end

    return {
        epoch = epoch or 0,
        sig = sig,
        slots = slots_data,
        source = addr_of(ip, port),
    }
end


-- patch (e): routing part of upstream parse_slots. Pure Lua, no yield: builds
-- the tables of a validated candidate into a new map. Nothing is shared with
-- the map in use.
local function build_map(cand)
    local slots_data = cand.slots

    -- mapping from slots to IPs and/or hostnames of servers
    -- Slot indices are integers 0-16383. Indices 1-16383 go into the array
    -- part for O(1) access; index 0 falls into the hash part (1 entry).
    local slots = new_tab(REDIS_SLOTS_TOTAL, 1)

    -- must be a fresh table
    local master_list = {}

    -- cache the complete list of servers present in cluster
    -- while the cluster is resharding (adding/removing nodes)
    -- this can differ from self.config.serv_list
    local servers = { serv_list = {} }

    -- Set when a node report carries the IP next to the hostname.
    local cluster_uses_ip = false
    local host_ip = {}

    for i = 1, #slots_data do
        -- Redis 6: { 0, 5460, { "172.26.0.21", 6379, "b050a28d860201c487891ecde77efc8a3935ea51" }, { "172.26.0.25", 6379, "20d96bc4a640fd244699e29274b2c94962def80e" } }
        -- Redis 7: { 0, 5460, { "rc-node-1", 6379, "3a4f2814802ca25a5c92dfc167674802126557d3", { "ip", "172.26.0.11" } }, { "rc-node-5", 6379, "f14b2cf710613f517374aefe7b84d9f013102ebe", { "ip", "172.26.0.15" } } }
        -- Redis 7: { 0, 5460, { "172.26.0.11", 6379, "64ff3bc4e8f4587c92bcfaa6c085e67417d44d5d", {} }, { "172.26.0.15", 6379, "9a63c473b928203b141d20a46be6784eb320ba0c", {} } }
        --
        -- data of a slots range like `[0, 5460]`
        local sub_range_data = slots_data[i]

        -- item 1 and 2 are the start slot and end slot
        local start_slot, end_slot = sub_range_data[1], sub_range_data[2]

        -- cache the servers responsible for [start_slot, end_slot]
        local sub_range_servers = { serv_list = {} }

        if #sub_range_data == 3 then
            ngx_log(NGX_INFO, "only master node present in slots info but able to continue")
        end
        -- retrieve the list of servers (including IPs and/or hostnames) for [start_slot, end_slot]
        for j = 3, #sub_range_data do
            -- Redis 6: { "172.26.0.21", 6379, "b050a28d860201c487891ecde77efc8a3935ea51" }
            -- Redis 7: { "rc-node-1", 6379, "3a4f2814802ca25a5c92dfc167674802126557d3", { "ip", "172.26.0.11" } }
            -- Redis 7: { "172.26.0.11", 6379, "64ff3bc4e8f4587c92bcfaa6c085e67417d44d5d", {} }
            local server_info = sub_range_data[j]

            local server_hostname_or_ip, server_port = server_info[1], tostring(server_info[2])

            local server_ip
            -- Redis 6: nil
            -- Redis 7: { "ip", "172.26.0.11" }
            -- Redis 7: {}
            local ip_tab = server_info[4]
            if ip_tab and type(ip_tab) == "table" and next(ip_tab) then
                server_ip = ip_tab[2]
            end
            local uses_ip = server_ip ~= nil and server_ip ~= server_hostname_or_ip
            if uses_ip then
                cluster_uses_ip = true
                host_ip[server_hostname_or_ip .. ":" .. server_port] = server_ip

                -- prioritize IP address over hostname as IP does not suffer from stale DNS cache
                local ip_port = { ip = server_ip, port = server_port }

                table_insert(sub_range_servers.serv_list, ip_port)
                table_insert(servers.serv_list, ip_port)

                -- master node is returned before slave nodes
                if j == 3 then
                    table_insert(master_list, ip_port)
                end
            end

            local hostname_port = { ip = server_hostname_or_ip, port = server_port }

            table_insert(sub_range_servers.serv_list, hostname_port)
            table_insert(servers.serv_list, hostname_port)

            -- master node is returned before slave nodes
            -- only insert this if not inserted above
            if not uses_ip and j == 3 then
                table_insert(master_list, hostname_port)
            end
        end

        -- sub_range_servers.serv_list:
        -- { { "172.26.0.11", 6379 }, { "rc-node-1", 6379 },
        --   { "172.26.0.14", 6379 }, { "rc-node-4", 6379 },
        --   { "172.26.0.17", 6379 }, { "rc-node-7", 6379 },
        -- }
        for slot = start_slot, end_slot do
            slots[slot] = sub_range_servers
        end
    end

    ngx_log(NGX_DEBUG, "finished initializing slot cache")
    -- servers.serv_list is the sum of all sub_range_servers.serv_list
    return {
        slots = slots,
        serv_list = servers.serv_list,
        masters = master_list,
        with_host = cluster_uses_ip,
        host_ip = host_ip,
        sig = cand.sig,
        epoch = cand.epoch,
    }
end


-- patch (e): true when the map already sends `moved.slot` to the node a MOVED
-- reply named (the reply was against a map since replaced).
local function routes_slot_to(M, moved)
    local item = M.slots[moved.slot]
    if not item then
        return false
    end
    local list = item.serv_list
    -- the master comes first; a hostname cluster lists its IP, then its name
    local masters = M.with_host and 2 or 1
    for i = 1, math.min(#list, masters) do
        if list[i].ip == moved.host and tostring(list[i].port) == tostring(moved.port) then
            return true
        end
    end
    return false
end


-- patch (e): true when a candidate maps `moved.slot` to the node a MOVED
-- reply named (by name or, on a hostname cluster, by IP).
local function maps_slot_to(slots_data, moved)
    local slot = moved.slot
    for i = 1, #slots_data do
        local range = slots_data[i]
        if type(range) == "table" and type(range[1]) == "number"
           and range[1] <= slot and slot <= range[2] then
            local master = range[3]
            if type(master) ~= "table" or tostring(master[2]) ~= tostring(moved.port) then
                return false
            end
            if master[1] == moved.host then
                return true
            end
            local ip_tab = master[4]
            return type(ip_tab) == "table" and ip_tab[2] == moved.host
        end
    end
    return false
end


-- patch (e): parse "MOVED <slot> <host>:<port>". The port follows the last
-- colon, so a bare IPv6 address works; a bracketed one ("[::1]:6380") loses its
-- brackets. An empty host (":6380") means the host of the node that sent the
-- reply, `answerer_ip`; with no answerer it cannot be resolved.
local function parse_moved(err, answerer_ip)
    if type(err) ~= "string" then
        return nil
    end
    local _, _, slot, host, port = string_find(err, "MOVED (%d+) (%S*):(%d+)")
    if not slot then
        return nil
    end
    if host == "" then
        if not answerer_ip then
            return nil
        end
        host = answerer_ip
    elseif string_sub(host, 1, 1) == "[" and string_sub(host, -1) == "]" then
        host = string_sub(host, 2, -2)
    end
    return { slot = tonumber(slot), host = host, port = port }
end
-- Redis texts that mean the server rejected the credentials. A dead connection or a
-- socket error does not match: a new secret cannot fix those.
local AUTH_REJECTED_MARKERS = {
    "WRONGPASS",                    -- Redis 6 and later
    "invalid username-password",    -- the WRONGPASS text on some compatible servers
    "invalid password",             -- Redis 5 and earlier: "ERR invalid password"
    "NOAUTH",                       -- a command reply; kept for future command-level checks
    -- The server removed the password. The caller may clear its credential.
    "called without any password configured",
    "Client sent AUTH, but no password is set",
}


local function is_auth_rejected(err)
    if type(err) ~= "string" then
        return false
    end

    for i = 1, #AUTH_REJECTED_MARKERS do
        if string_find(err, AUTH_REJECTED_MARKERS[i], 1, true) then
            return true
        end
    end

    return false
end



-- Error replies that say the cluster view may be stale or the node cannot
-- serve now. resty.redis reports them as `false, err`, the same shape as a
-- malformed command. A syntax error, a WRONGTYPE, a script's own error: the
-- node answered for the slot, so the map is right and nothing walks.
local CLUSTER_CODES = {
    "CLUSTERDOWN",
    "MASTERDOWN",
    "LOADING",
    "READONLY",
    "TRYAGAIN",
}


-- The code of a cluster-level reply, or nil. A reply is cluster-level only when
-- it starts with the code followed by a space or the end of the text, or has
-- the Redis 6 script wrapper ("ERR Error running script ... -CODE ..."). A code
-- anywhere else (a script message that mentions READONLY) is an application
-- error.
local function cluster_code(err)
    if type(err) ~= "string" then
        return nil
    end

    for i = 1, #CLUSTER_CODES do
        local code = CLUSTER_CODES[i]
        local size = #code
        if string_sub(err, 1, size) == code then
            local after = string_sub(err, size + 1, size + 1)
            if after == "" or after == " " then
                return code
            end
        end
    end

    if string_sub(err, 1, 24) == "ERR Error running script" then
        for i = 1, #CLUSTER_CODES do
            if string_find(err, "-" .. CLUSTER_CODES[i] .. " ", 1, true) then
                return CLUSTER_CODES[i]
            end
        end
    end

    return nil
end


local function is_cluster_level_error(err)
    return cluster_code(err) ~= nil
end


-- `ngx.log` rejects a table without `__tostring`, a function and a thread. A hook can
-- raise those, and the log call must not raise a second error.
local function to_string(value)
    local ok, str = pcall(tostring, value)
    if ok then
        return str
    end

    return "unknown error"
end


-- Repeat AUTH once when the caller can change the credentials:
-- `config.auth_config_reconfigurer(self, err)` returns `true` after it updated `self.config`.
-- AUTH fails before the library sends a command to this node, so no command runs twice.
-- An error in the function must not stop the request, so the library logs it and reports the
-- original AUTH error.
--
-- patch (e): a walk passes `expired`, a function that says the node's deadline has
-- passed. The hook does not run then (its answer could not be used), and when it
-- returns after the deadline the retry is not sent.
local function check_auth_with_retry(self, redis_client, expired)
    local ok, auth_err = check_auth(self, redis_client)
    if not auth_err then
        return ok, auth_err
    end

    local reconfigure = self.config.auth_config_reconfigurer
    if type(reconfigure) ~= "function" or not is_auth_rejected(auth_err) then
        return ok, auth_err
    end
    if expired and expired() then
        return ok, auth_err
    end

    -- Read the caller pool name before the hook runs: the hook may change the config.
    -- `set_base_pool_name` treats only a string as a caller pool name.
    local pool = self.config.connect_opts and self.config.connect_opts.pool
    local user_pool = type(pool) == "string" and pool or nil

    local called, retry = pcall(reconfigure, self, auth_err)
    if not called then
        ngx_log(NGX_ERR, "auth_config_reconfigurer failed: ", to_string(retry))
        return ok, auth_err
    end

    if retry == true then
        if not user_pool then
            -- Move the pool name before the retry: another coroutine can connect while
            -- the retry waits on the network.
            local refreshed, refresh_err = refresh_base_pool_name(self.config, user_pool)
            if not refreshed then
                ngx_log(NGX_ERR, "failed to refresh the pool name: ", refresh_err)
            end
        end

        if expired and expired() then
            return nil, WALK_DEADLINE
        end
        ok, auth_err = check_auth(self, redis_client)
    end

    return ok, auth_err
end
local function unlock(self, lock, msg)
    if not lock then
        return nil, "lock can not be nil"
    end

    local ok, err = lock:unlock()
    if not ok then
        return nil, "failed to unlock in " .. msg .. " slot cache: " .. err
    end

    return true, nil
end


-- patch (e): the walk's client gets a deadline socket, the technique of
-- `share_budget` in redis_transport.lua. Before every connect, TLS handshake,
-- send and receive it reads the clock, refuses with "walk deadline" when
-- less than a millisecond is left before `node_deadline`, and otherwise sets
-- the three socket timeouts to min(configured, left). No socket call can end
-- after the deadline: a reply in many parts, a send plus its read and the
-- repeated AUTH are all covered. Returns the real socket, or nil when the
-- client has none.
local function install_deadline_socket(red, config, node_deadline)
    local sock = rawget(red, "_sock")
    if type(sock) ~= "table" and type(sock) ~= "userdata" then
        return nil
    end
    local connect_timeout = config.connect_timeout or DEFAULT_CONNECTION_TIMEOUT
    local send_timeout = config.send_timeout or DEFAULT_SEND_TIMEOUT
    local read_timeout = config.read_timeout or DEFAULT_READ_TIMEOUT

    -- Time left before the node's deadline, in whole milliseconds; the three
    -- socket timeouts are set to min(configured, left). Nil when under 1 ms.
    local function arm()
        local left = math.floor((node_deadline - now_s()) * 1000)
        if left < 1 then
            return nil
        end
        sock:settimeouts(math.min(connect_timeout, left), math.min(send_timeout, left),
                         math.min(read_timeout, left))
        return left
    end

    local function guarded(method)
        return function(_, ...)
            if not arm() then
                return nil, WALK_DEADLINE
            end
            return sock[method](sock, ...)
        end
    end

    -- OpenResty re-arms the read timeout after every partial read, so one
    -- `receive(n)` of a reply that trickles in can end long after the timeout
    -- that was set. A sized read is therefore made of `receiveany` calls: each
    -- returns after the first data (or the timeout), and the deadline is checked
    -- and the timeouts are set again before the next one. A line read
    -- (`receive("*l")`, the short header of a reply) stays one call.
    local receive_any = sock.receiveany
    local function receive(_, pattern)
        if type(pattern) ~= "number" or not receive_any then
            if not arm() then
                return nil, WALK_DEADLINE
            end
            -- ngx raises on an explicit nil: resty.redis reads a line with no argument
            if pattern == nil then
                return sock:receive()
            end
            return sock:receive(pattern)
        end
        local parts, got = {}, 0
        while got < pattern do
            if not arm() then
                return nil, WALK_DEADLINE, table_concat(parts)
            end
            local data, err, partial = sock:receiveany(pattern - got)
            if not data then
                return nil, err, table_concat(parts) .. (partial or "")
            end
            parts[#parts + 1] = data
            got = got + #data
        end
        return table_concat(parts)
    end

    red._sock = setmetatable({
        connect = guarded("connect"),
        sslhandshake = guarded("sslhandshake"),
        send = guarded("send"),
        receive = receive,
    }, { __index = function(_, key)
        local value = sock[key]
        if type(value) == "function" then
            return function(_, ...) return value(sock, ...) end
        end
        return value
    end })

    return sock
end


-- patch (e): the order of a walk. After a MOVED, the node that answered it
-- and the MOVED target; then the worker's last good node, the masters of the
-- current map and its other nodes; then the config seeds. A cold worker has
-- only the seeds. Nodes that failed within NODE_FAIL_WINDOW go last.
local function walk_order(self, moved, answerer)
    local name = self.config.name
    local M = maps[name]
    local list, seen = {}, {}
    local function add(node)
        if node and node.ip then
            local addr = addr_of(node.ip, node.port)
            if not seen[addr] then
                seen[addr] = true
                list[#list + 1] = node
            end
        end
    end

    if moved then
        add(answerer)
        add({ ip = moved.host, port = tonumber(moved.port) })
    end
    if M then
        add(last_good[name])
        for _, node in ipairs(M.masters) do
            add(node)
        end
        for _, node in ipairs(M.serv_list) do
            add(node)
        end
    end
    for _, node in ipairs(self.config.serv_list) do
        add(node)
    end

    local failed = node_failed_at[name]
    if not failed then
        return list
    end
    local now = ngx.now()
    local fresh, recent = {}, {}
    for _, node in ipairs(list) do
        local at = failed[addr_of(node.ip, node.port)]
        if at and now - at < NODE_FAIL_WINDOW then
            recent[#recent + 1] = node
        else
            fresh[#fresh + 1] = node
        end
    end
    for _, node in ipairs(recent) do
        fresh[#fresh + 1] = node
    end
    return fresh
end


-- patch (e): what a candidate means against the current map `M`:
--   "install"  the map replaces M
--   "confirm"  the same map: keep M
--   "raise"    the same map at a higher epoch: keep the tables, raise the epoch
--   "keep"     same epoch, another map, and no evidence against M: keep M
--   "lower"    older than M: never installed while a node reports epoch >= M.epoch
local function verdict_for(M, cand, evidence)
    if not M then
        return "install"
    end
    if cand.epoch > M.epoch then
        return cand.sig == M.sig and "raise" or "install"
    end
    if cand.epoch == M.epoch then
        if cand.sig == M.sig then
            return "confirm"
        end
        return evidence and "install" or "keep"
    end
    return "lower"
end


-- One walk: returns "installed", "confirmed" or nil, and an error text. Third
-- result: { cold, h0 } for the hint bookkeeping of the caller.
--
-- patch (e): `deadline` is the hard end of the whole walk (budget =
-- max_connection_timeout); each node gets at most a third of the budget. A
-- reply that arrives after the deadline is dropped. The walk goes on past a
-- node that fails a check (patch c); only the candidate rules of the install
-- table decide what is installed.
local function run_walk(self, reason, moved, answerer)
    local config = self.config
    local name = config.name
    local M = maps[name]
    local dict = gen_dict(self)
    local h0 = dict and dict:get(hint_key(name)) or nil
    local info = { cold = M == nil, h0 = h0 }

    local budget = config.max_connection_timeout or DEFAULT_MAX_CONNECTION_TIMEOUT
    local deadline = now_s() + budget / 1000
    local node_budget = budget / 3000
    local evidence = EVIDENCE[reason] == true
    local errors = {}
    local deadline_err = "max_connection_timeout of " .. budget .. "ms reached (" .. WALK_DEADLINE .. ")"

    local function late()
        return now_s() >= deadline
    end

    -- Set when any node of this walk reports an epoch at or above the current
    -- map's, whether or not its candidate is used: the epoch reset needs a walk
    -- in which every node reports a lower one.
    local heard_current = false
    local epoch0 = M and M.epoch

    -- Connect to a node and read a candidate. Returns the candidate, or nil
    -- and true when the walk is over (the deadline passed).
    local function query(node)
        local ip, port = node.ip, node.port
        local node_deadline = math.min(deadline, now_s() + node_budget)
        local red = redis:new()
        local real = install_deadline_socket(red, config, node_deadline)

        local function bail(err)
            if real then
                red._sock = real
            end
            red:close()
            note_node_failed(self, ip, port)
            if err then
                table_insert(errors, err)
            end
            if late() then
                table_insert(errors, deadline_err)
                return nil, true
            end
            return nil, false
        end

        -- attempt to connect DEFAULT_MAX_CONNECTION_ATTEMPTS times to redis
        -- Kong currently does not configure 'max_connection_attempts'
        -- waiting-room patch (e): the attempts on one node share its slice,
        -- so a node that drops SYNs cannot spend the whole walk budget.
        local ok, err
        for k = 1, config.max_connection_attempts or DEFAULT_MAX_CONNECTION_ATTEMPTS do
            -- for each ip:port pair, we try at least once before check total timeout
            ok, err = connect_with_pool(red, ip, port, config)
            if ok then break end
            ngx_log(NGX_ERR, "unable to connect ip:port ", ip, ":", port, ", attempt ", k, ", error: ", err)
            table_insert(errors, err)
            if err == WALK_DEADLINE or late() or node_deadline - now_s() < 0.001 then break end
        end
        if not ok then
            return bail()
        end

        -- waiting-room patch (c): a node that fails AUTH, the cluster state
        -- or the version check (a frozen or isolated node, a node that left
        -- the cluster) must not end the walk: record the error and try the
        -- next node, within the same total walk budget.
        local _, auth_err = check_auth_with_retry(self, red, function()
            return node_deadline - now_s() < 0.001
        end)
        if auth_err then
            return bail(auth_err)
        end
        if late() then
            return bail()
        end

        -- ensure cluster status is ok
        local _, status_err, epoch = check_status(self, red)
        if epoch0 and epoch and epoch >= epoch0 then
            heard_current = true
        end
        if status_err then
            return bail(status_err)
        end
        if late() then
            return bail()
        end

        -- the version is logged when the worker has no map
        if not M then
            local _, version_err = check_version(self, red)
            if version_err then
                return bail(version_err)
            end
            if late() then
                return bail()
            end
        end

        local cand, slots_err = fetch_candidate(red, ip, port, epoch)
        if not cand then
            ngx_log(NGX_DEBUG, "failed to fetch slots from ", ip, ":", port)
            return bail(slots_err)
        end
        if late() then
            return bail()
        end

        if real then
            red._sock = real
        end
        -- only put back to connection pool when there are not errors
        release_connection(red, config)
        return cand
    end

    local list = walk_order(self, moved, answerer)
    ngx_log(NGX_DEBUG, "fetching slots from: ", #list, " servers")

    -- A candidate of M's epoch with another map after `hint` and `background`
    -- (no evidence against M) keeps M. The walk goes on, since a later node may
    -- show M's own map at a higher epoch; a walk that only met such candidates
    -- is confirmed.
    local kept = false
    local lower, lower_node                 -- best candidate older than M
    local tried_all = true
    local result, accepted

    local function accept(kind, cand, node)
        result = kind
        accepted = cand
        last_good[name] = { ip = node.ip, port = node.port }
    end

    for i = 1, #list do
        local node = list[i]
        if (deadline - now_s()) * 1000 < 1 then
            table_insert(errors, deadline_err)
            tried_all = false
            break
        end

        local cand, over = query(node)
        if over then
            tried_all = false
            break
        end

        if cand then
            if moved and not maps_slot_to(cand.slots, moved) then
                local stale = "candidate from " .. cand.source .. " does not map slot "
                    .. moved.slot .. " to " .. moved.host .. ":" .. moved.port
                ngx_log(NGX_INFO, stale)
                table_insert(errors, stale)
            else
                local verdict = verdict_for(M, cand, evidence)
                if verdict == "install" then
                    accept("installed", cand, node)
                elseif verdict == "confirm" then
                    accept("confirmed", cand, node)
                elseif verdict == "raise" then
                    -- the same map at a higher epoch: keep the tables
                    M.epoch = cand.epoch
                    accept("confirmed", nil, node)
                elseif verdict == "keep" then
                    kept = true
                else
                    local older = "candidate from " .. cand.source .. " has epoch "
                        .. cand.epoch .. " below the current " .. M.epoch
                    ngx_log(NGX_INFO, older)
                    table_insert(errors, older)
                    if not lower or cand.epoch > lower.epoch then
                        lower, lower_node = cand, node
                    end
                end
            end
        end

        if result then
            break
        end
    end

    -- The memory counts only against the map it was written against.
    local seen = lower_seen[name]
    if seen then
        local current = maps[name]
        if not current or current.sig ~= seen.base_sig or current.epoch ~= seen.base_epoch then
            seen = nil
            lower_seen[name] = nil
        end
    end
    local remembered = false

    if not result then
        if kept then
            result = "confirmed"
            info.kept = true
        elseif lower and evidence and not heard_current then
            -- the cluster was rebuilt: all nodes heard report a lower epoch,
            -- none the current one or more, and this worker has evidence
            -- against its map. Install when every node of the list was tried,
            -- or when the previous evidence walk ended the same way with the
            -- same lower sig (retired addresses that drop silently can spend
            -- every walk before the list ends).
            if tried_all or (seen and seen.sig == lower.sig) then
                accept("installed", lower, lower_node)
            else
                -- stamped with the epoch captured at the walk start: M.epoch
                -- may have been raised in place while the walk yielded
                lower_seen[name] = { sig = lower.sig, base_sig = M.sig, base_epoch = epoch0 }
                remembered = true
            end
        end
    end
    -- Any evidence walk that did not end on a lower sig it remembered this
    -- time (no candidate included) drops the memory; a hint walk leaves it.
    if heard_current or result == "installed" or (evidence and not remembered) then
        lower_seen[name] = nil
    end

    if not result then
        local err = "failed to fetch slots: " .. table_concat(errors, ";")
        ngx_log(NGX_ERR, err)
        return nil, err, info
    end

    if accepted and result == "installed" then
        -- The walk yielded on the network. When the installed map is no longer
        -- the one the walk began with (another walk of this worker finished
        -- while this one ran, e.g. after its lock was lost), judge against what
        -- is installed now: never a lower epoch, nothing for the same map.
        local current = maps[name]
        if current and (current ~= M or current.epoch ~= epoch0) then
            if accepted.epoch < current.epoch then
                ngx_log(NGX_INFO, "candidate from ", accepted.source, " has epoch ", accepted.epoch,
                        " below the installed ", current.epoch, ": kept the installed map")
                result = "confirmed"
            elseif accepted.sig == current.sig then
                current.epoch = math.max(current.epoch, accepted.epoch)
                result = "confirmed"
            end
        end
        if result == "installed" then
            maps[name] = build_map(accepted)
        end
    end
    return result, nil, info
end


-- ngx.worker.id() is nil in the master process and in a privileged agent. The
-- pid keeps an old and a new worker with the same id apart during a reload.
local function worker_key()
    local id = ngx.worker.id()
    local pid = ngx.worker.pid()
    if id == nil then
        return "p" .. pid
    end
    return id .. ":" .. pid
end



local function walk_state(name)
    local st = walks[name]
    if not st then
        st = { misses = 0, seq = 0 }
        walks[name] = st
    end
    return st
end


-- patch (e): what a finished walk means for the limiter and the hint.
local function after_walk(self, st, reason, status, err, info)
    local name = self.config.name
    local dict = gen_dict(self)

    st.err = err
    if status == "installed" then
        st.misses = 0
        st.backoff_until = nil
    elseif reason ~= "hint" and not (info and info.kept) then
        -- a walk that installed no different map is a miss; a walk that kept
        -- the map after a same-epoch disagreement (hint or background) is not
        st.misses = st.misses + 1
        local delay = math.min(BACKOFF_MAX, BACKOFF_BASE * 2 ^ (st.misses - 1))
        st.backoff_until = now_s() + delay * (0.5 + 0.5 * random())
    end

    if not dict or not status then
        -- a failed walk leaves seen_hint: the next command tries again, under the limiter
        return
    end

    if status == "installed" then
        remove_legacy_keys(dict, name)
        if not info.cold and info.h0 == seen_hint[name] and dict:get(hint_key(name)) == info.h0 then
            -- this worker was up to date and found the change by its own evidence: announce
            local value, incr_err = dict:incr(hint_key(name), 1, 0)
            if value then
                seen_hint[name] = value
                return
            end
            ngx_log(NGX_ERR, "failed to announce the slot map of ", name, ": ", incr_err)
        end
    end
    seen_hint[name] = info.h0
end


-- `opts.reason`: what made the caller refresh (init, moved, ask, conn, cluster,
--   map, hint, background); a call without one is `conn`, or `background` for
--   the view with refresh_reuse_failed == false.
-- `opts.moved`: the MOVED reply that caused this refresh, { slot, host, port };
--   `opts.answerer`: the node { ip, port } that sent it.
-- patch (e): single-flight, limiter and walk. Returns true, or nil and an
-- error; `LIMITED` means no walk was started.
function _M.refresh_slots(self, opts)
    local config = self.config
    local name = config.name
    local moved = opts and opts.moved
    local reason = opts and opts.reason
        or (config.refresh_reuse_failed == false and "background")
        or "conn"
    local st = walk_state(name)
    local budget_s = (config.max_connection_timeout or DEFAULT_MAX_CONNECTION_TIMEOUT) / 1000

    -- a map that already follows the MOVED needs no fetch
    local function routed()
        local M = maps[name]
        return moved and M and routes_slot_to(M, moved)
    end

    -- the limiter: walk starts at least WALK_GAP apart for every reason; after
    -- a miss only a MOVED and the background view may walk before the backoff ends
    -- A constructor that is refused gets the error of the last walk.
    local function refusal()
        local t = now_s()
        if (st.last_start and t - st.last_start < WALK_GAP)
           or (st.backoff_until and t < st.backoff_until
               and reason ~= "moved" and reason ~= "background") then
            return reason == "init" and st.err or LIMITED
        end
    end

    if routed() then
        return true
    end

    -- A walk of this worker in flight (not one older than its budget plus a
    -- second: its walker was killed) is waited for, not limited.
    local inflight = st.inflight and now_s() - st.started_at <= budget_s + 1
    if not inflight then
        local why = refusal()
        if why then
            return nil, why
        end
    end

    local seq_at_wait = st.seq
    -- waiting-room patch (d): the lock wait is configurable; upstream waits 5 s.
    -- patch (e): the lock frees itself one second after the walk budget, so a
    -- killed walker cannot hold it for ever. resty.lock clamps one wait to the
    -- exptime, so the whole wait is a loop of attempts, each for the time left
    -- (at most the exptime), until the lock is taken or the wait has passed.
    local lock_exptime = budget_s + 1
    local wait_until = now_s() + (config.refresh_lock_timeout or 5)
    local refresh_lock_key = (config.refresh_lock_key or DEFAULT_REFRESH_DICT_NAME) .. worker_key()
    local lock
    while true do
        local new_err
        lock, new_err = resty_lock:new(config.dict_name or DEFAULT_SHARED_DICT_NAME,
                                       { timeout = math.min(math.max(wait_until - now_s(), 0), lock_exptime),
                                         exptime = lock_exptime })
        if not lock then
            ngx_log(NGX_ERR, "failed to create lock in refreshing slot cache: ", new_err)
            return nil, new_err
        end
        local elapsed, lock_err = lock:lock(refresh_lock_key)
        if elapsed then
            break
        end
        -- (a remainder under a millisecond ends the wait: one more attempt
        -- would only spin)
        if lock_err ~= "timeout" or wait_until - now_s() < 0.001 then
            ngx_log(NGX_ERR, "failed to acquire the lock in refreshing slot cache: ", lock_err)
            return nil, lock_err
        end
    end

    local function locked()
        -- waiting-room patch (d): single-flight. Reuse only a result of a walk
        -- that completed after this call began waiting for the lock (sequence
        -- number). A failed walk is shared too, so request waiters do not
        -- serialize walks during an outage, unless the caller sets
        -- refresh_reuse_failed = false (the background view, which has a
        -- wider walk budget).
        if st.seq > seq_at_wait and (st.err == nil or config.refresh_reuse_failed ~= false) then
            if st.err then
                return nil, st.err
            end
            return true
        end

        if routed() then
            return true
        end
        local why = refusal()
        if why then
            return nil, why
        end

        st.inflight = true
        st.started_at = now_s()
        st.last_start = st.started_at
        local status, walk_err, info = run_walk(self, reason, moved, opts and opts.answerer)
        st.inflight = false
        st.seq = st.seq + 1
        after_walk(self, st, reason, status, walk_err, info)
        if not status then
            return nil, walk_err
        end
        return true
    end

    local ok, result, result_err = pcall(locked)
    st.inflight = false
    unlock(self, lock, "refreshing")
    if not ok then
        error(result, 0)
    end
    return result, result_err
end


function _M.init_slots(self)
    local name = self.config.name
    if maps[name] then
        -- already initialized
        return true
    end

    local _, err = self:refresh_slots({ reason = "init" })
    if maps[name] then
        return true
    end
    return nil, err or "failed to initialize the slot cache"
end

function _M.new(_, config)
    if not config.name then
        return nil, " redis cluster config name is empty"
    end
    -- A hook that is not a function never fires, so the caller gets no clue.
    local reconfigurer = config.auth_config_reconfigurer
    if reconfigurer ~= nil and reconfigurer ~= false and reconfigurer ~= ngx.null
       and type(reconfigurer) ~= "function" then
        return nil, "auth_config_reconfigurer must be a function"
    end
    if not config.serv_list or #config.serv_list < 1 then
        return nil, " redis cluster config serv_list is empty"
    end

    local inst = { config = config }
    inst = setmetatable(inst, mt)

    local ok, err = set_base_pool_name(inst.config)
    if not ok then
      return nil, err
    end

    local _, err = inst:init_slots()
    if err then
        return nil, err
    end

    return inst
end

-- export for testing: the hint value this worker has acted on, the signature
-- and the epoch of its map, and the map itself
function _M._slot_state(self)
    local name = self.config.name
    local M = maps[name]
    return seen_hint[name], M and M.sig, M and M.epoch, M
end


-- patch (e): before a command routes. A hint different from the one this worker
-- has acted on means someone saw a change: fetch before the command is sent. A
-- walk that fails or is limited leaves the command to route with the current
-- map; the worker's own evidence takes over.
local function sync_before_route(self)
    local name = self.config.name
    if not maps[name] then
        return
    end
    local dict = gen_dict(self)
    if dict and dict:get(hint_key(name)) ~= seen_hint[name] then
        self:refresh_slots({ reason = "hint" })
    end
end


-- `with_host`: patch (e), the routing mode of the map `serv_list` came from.
local function pick_node(self, serv_list, slot, magic_random_seed, ip_host_index, with_host)
    local host
    local port
    local slave
    local index

    if not serv_list or #serv_list < 1 then
        if slot then
            ngx_log(NGX_DEBUG, "pick node for slot ", slot)
        end
        return nil, nil, nil, "serv_list is empty"
    end

    if magic_random_seed and type(magic_random_seed) ~= "number" then
        return nil, nil, nil, "magic_random_seed must be a number"
    end

    if ip_host_index then
        if type(ip_host_index) ~= "number" then
            return nil, nil, nil, "ip_host_index must be a number"
        end

        -- 1: pick IP first
        -- 2: then pick hostname
        ip_host_index = ip_host_index % 2
        if ip_host_index == 0 then
            ip_host_index = 2
        end

    else
        ip_host_index = 1
    end

    -- slave nodes can be picked; however
    -- Kong currently does not configure this option
    if self.config.enable_slave_read then
        if magic_random_seed then
            index = magic_random_seed % #serv_list
            if index == 0 then
                index = #serv_list
            end
        else
            index = math.random(#serv_list)
        end

        -- cluster slots will always put the master node before slave nodes
        -- serv_list:
        -- { { master_ip, master_port }, { master_host, master_port },
        --   { slave_ip, slave_port }, { slave_host, slave_port },
        --   { slave_ip, slave_port }, { slave_host, slave_port },
        -- }
        if with_host then
            -- pick IP
            if ip_host_index == 1 and index % 2 == 0 then
                index = index - 1
            end
            -- pick hostname
            if ip_host_index == 2 and index % 2 == 1 then
                index = index + 1
            end

            slave = index > 2

        else
            slave = index > 1
        end

    -- only pick the master node (IP or hostname)
    else
        if with_host then
            index = ip_host_index
        else
            index = 1
        end

        slave = false
    end

    host = serv_list[index].ip
    port = serv_list[index].port

    ngx_log(NGX_INFO, "index: ", index, ", pick node: ", host, ":", port)

    return host, port, slave
end


local ask_host_and_port = {}
local function parse_ask_signal(res)
    --ask signal sample:ASK 12191 127.0.0.1:7008, so we need to parse and get 127.0.0.1, 7008
    if res ~= ngx.null then
        if type(res) == "string" and string_sub(res, 1, 3) == "ASK" then
            local matched = re_match(res, [[^ASK [^ ]+ ([^:]+):([^ ]+)]], "jo", nil, ask_host_and_port)
            if not matched then
                return nil, nil
            end
            return matched[1], matched[2]
        end
        if type(res) == "table" then
            for i = 1, #res do
                if type(res[i]) == "string" and string_sub(res[i], 1, 3) == "ASK" then
                    local matched = re_match(res[i], [[^ASK [^ ]+ ([^:]+):([^ ]+)]], "jo", nil, ask_host_and_port)
                    if not matched then
                        return nil, nil
                    end
                    return matched[1], matched[2]
                end
            end
        end
    end
    return nil, nil
end


local function has_moved_signal(res)
    if res ~= ngx.null then
        if type(res) == "string" and string_sub(res, 1, 5) == "MOVED" then
            return true
        else
            if type(res) == "table" then
                for i = 1, #res do
                    if type(res[i]) == "string" and string_sub(res[i], 1, 5) == "MOVED" then
                        return true
                    end
                end
            end
        end
    end
    return false
end


local function generate_magic_seed(M)
    --For pipeline, We don't want request to be forwarded to all channels, eg. if we have 3*3 cluster(3 master 2 replicas) we
    --alway want pick up specific 3 nodes for pipeline requests, instead of 9.
    --Currently we simply use (num of allnode)%count as a randomly fetch. Might consider a better way in the future.
    -- use the dynamic serv_list instead of the static config serv_list
    return math.random(#M.serv_list)
end


-- An ASK reply names the address to use. On a Redis 7 cluster that announces
-- hostnames, that address is a hostname and the map also holds the IP of the
-- same node. Return the IP first, then the address of the reply.
local function ask_targets(M, host, port)
    local ip = M.host_ip[host .. ":" .. tostring(port)]
    if ip and ip ~= host then
        return { { ip = ip, port = port }, { ip = host, port = port } }
    end
    return { { ip = host, port = port } }
end


-- patch (e): READONLY or ASKING failed on a fresh connection. `nil` is a socket
-- error (the node goes last in a walk and the map may be stale); `false` is an
-- error reply, which walks only when it is cluster-level.
local function refresh_after_setup_failure(self, ip, port, ok, err)
    if ok == nil then
        note_node_failed(self, ip, port)
        self:refresh_slots({ reason = "conn" })
    elseif cluster_code(err) then
        self:refresh_slots({ reason = "cluster" })
    end
end


local function handle_command_with_retry(self, target_ip, target_port, asking, cmd, key, ...)
    local config = self.config

    -- key will be passed to resty.redis
    local slot = redis_slot(normalize_key(key))

    local magic_random_seed
    local loop_counter = config.max_redirection or DEFAULT_MAX_REDIRECTION

    -- `asking` says that the next attempt sends ASKING, and a MOVED clears it.
    -- `followed_ask` says that this call came from an ASK and never changes: when the
    -- target answers MOVED and the source answers ASK again, a second ASK must end the
    -- request instead of recursing for ever.
    local followed_ask = asking

    -- patch (e): a MOVED target forced by the caller or by a refused walk is
    -- older than any map installed since: `forced_map` is the map it came from.
    local forced_map = not asking and target_ip ~= nil and maps[config.name] or nil

    for k = 1, loop_counter do
        if k > 1 then
            ngx_log(NGX_NOTICE, "handle retry attempts:", k, " for cmd:", cmd, " key:", key)
        end

        -- patch (e): a hint says another worker saw a change: fetch first
        sync_before_route(self)

        -- the fetch installed another map: it decides, not the queued target
        if forced_map and maps[config.name] ~= forced_map then
            target_ip, target_port, forced_map = nil, nil, nil
        end

        -- patch (e): the map is read once for this attempt. An install replaces
        -- the reference only, so this attempt keeps a complete, consistent map
        -- (server list, routing mode, ASK addresses) across the yields below.
        local M = maps[config.name]
        local item = M and M.slots[slot]
        if item == nil then
            self:refresh_slots({ reason = "map" })
            return nil, "not slots information present, nginx might have never successfully executed cluster(\"slots\")"
        end
        local serv_list = item.serv_list
        local with_host = M.with_host
        magic_random_seed = magic_random_seed or generate_magic_seed(M)

        local ip, port, slave, err
        local ok, connerr

        local redis_client = redis:new()
        redis_client:set_timeouts(config.connect_timeout or DEFAULT_CONNECTION_TIMEOUT,
                                  config.send_timeout or DEFAULT_SEND_TIMEOUT,
                                  config.read_timeout or DEFAULT_READ_TIMEOUT)

        if target_ip ~= nil and target_port ~= nil then
            -- asking redirection should only happens at master nodes
            slave = false

            -- A hostname cluster names the target with a hostname. The slot map holds
            -- its IP, and the IP does not suffer from a stale DNS cache. Only the
            -- connect falls back: the command is sent once.
            local targets = ask_targets(M, target_ip, target_port)
            for i = 1, #targets do
                ip, port = targets[i].ip, targets[i].port
                ok, connerr = connect_with_pool(redis_client, ip, port, self.config)
                if ok then break end
            end
        else
            -- Redis 7: try IP first and then hostname as IP does not suffer from stale DNS cache
            local tries = with_host and 2 or 1
            for i = 1, tries do
                ip, port, slave, err = pick_node(self, serv_list, slot, magic_random_seed, i, with_host)
                if err then
                    ngx_log(NGX_ERR, "pickup node failed, will return failed for this request, meanwhile refreshing slotcache ", err)
                    self:refresh_slots({ reason = "map" })
                    return nil, err
                end

                ok, connerr = connect_with_pool(redis_client, ip, port, self.config)
                if ok then break end
            end
        end

        if ok then
            local _, auth_err = check_auth_with_retry(self, redis_client)
            if auth_err then
                redis_client:close()
                -- patch (e): a rejected credential says nothing about the map; a
                -- node that does not answer goes last in a walk and is evidence
                if not is_auth_rejected(auth_err) then
                    note_node_failed(self, ip, port)
                    self:refresh_slots({ reason = "conn" })
                end
                return nil, auth_err
            end
            if slave then
                --set readonly
                ok, err = redis_client:readonly()
                if not ok then
                    redis_client:close()
                    refresh_after_setup_failure(self, ip, port, ok, err)
                    return nil, err
                end
            end

            if asking then
                --executing asking
                ok, err = redis_client:asking()
                if not ok then
                    redis_client:close()
                    refresh_after_setup_failure(self, ip, port, ok, err)
                    return nil, err
                end
            end

            local need_to_retry = false
            local res
            if cmd == "eval" or cmd == "evalsha" then
                res, err = redis_client[cmd](redis_client, ...)
            else
                res, err = redis_client[cmd](redis_client, key, ...)
            end

            if err then
                if string_sub(err, 1, 5) == "MOVED" or has_moved_signal(res) then
                    ngx_log(NGX_DEBUG, "find MOVED signal, trigger retry for normal commands, cmd:", cmd, " key:", key)
                    -- if retry with moved, we will not asking to specific ip:port anymore
                    target_ip = nil
                    target_port = nil
                    asking = false
                    local moved = parse_moved(err, ip)
                    if moved and moved.host == ip and moved.port == tostring(port) then
                        ngx_log(NGX_DEBUG, "nested moved redirection detected, refreshing slots ...")
                    end
                    redis_client:close()
                    -- patch (e): the MOVED target checks the fetched map; the node
                    -- that sent it starts the walk
                    local refreshed, refresh_err = self:refresh_slots({
                        reason = "moved", moved = moved, answerer = { ip = ip, port = port },
                    })
                    if not refreshed and refresh_err == LIMITED and moved then
                        -- the limiter refused a walk: go straight to the MOVED target
                        target_ip = moved.host
                        target_port = moved.port
                        forced_map = maps[config.name]
                    end
                    need_to_retry = true

                elseif string_sub(err, 1, 3) == "ASK" then
                    ngx_log(NGX_DEBUG, "handle asking for normal commands, cmd:", cmd, " key:", key)
                    if followed_ask then
                        -- Should not happen after asking target ip:port and still return ask, if so, return error.
                        redis_client:close()
                        self:refresh_slots({ reason = "ask" })
                        return nil, "nested asking redirection occurred, client cannot retry"
                    else
                        local ask_host, ask_port = parse_ask_signal(err)

                        if ask_host ~= nil and ask_port ~= nil then
                            -- only put back to connection pool when there are no errors
                            release_connection(redis_client, config)
                            return handle_command_with_retry(self, ask_host, ask_port, true, cmd, key, ...)
                        else
                            redis_client:close()
                            self:refresh_slots({ reason = "ask" })
                            return nil, " cannot parse ask redirection host and port: msg is " .. err
                        end
                    end

                elseif res == nil then
                    --There might be node fail, we should also refresh slot cache
                    redis_client:close()
                    -- patch (e): a socket error, not a reply
                    note_node_failed(self, ip, port)
                    self:refresh_slots({ reason = "conn" })
                    return nil, err
                else
                    local code = cluster_code(err)
                    if code then
                        redis_client:close()
                        self:refresh_slots({ reason = "cluster" })
                        if code == "CLUSTERDOWN" then
                            return nil, "Cannot executing command, cluster status is failed!"
                        end
                        return nil, err
                    end
                    -- patch (e): any other error reply (NOSCRIPT after a restart
                    -- or failover, a script's WR_V7_* error, WRONGTYPE, a syntax
                    -- error): the node answered for this slot, so the map is
                    -- right and the connection is reusable. No slot refresh.
                    release_connection(redis_client, config)
                    return nil, err
                end
            end
            if not need_to_retry then
                -- only put back to connection pool when there are no errors
                release_connection(redis_client, config)
                return res, err
            end
        else
            --There might be node fail, we should also refresh slot cache
            note_node_failed(self, ip, port)
            self:refresh_slots({ reason = "conn" })
            if k == loop_counter then
                -- only return after allowing for `loop_counter` attempts
                return nil, "tried " .. loop_counter .. " times: " .. connerr
            end
        end
    end
    return nil, "failed to execute command, reaches maximum redirection attempts"
end


local function _do_cmd_master(self, cmd, key, ...)
    local errors = {}

    -- patch (e): a hint says another worker saw a change: fetch first
    sync_before_route(self)

    -- patch (e): the master list of one map, taken once
    local M = maps[self.config.name]
    if not M then
        return nil, "no master nodes in the slot cache"
    end

    for _, master in ipairs(M.masters) do
        local redis_client = redis:new()
        redis_client:set_timeouts(self.config.connect_timeout or DEFAULT_CONNECTION_TIMEOUT,
                                  self.config.send_timeout or DEFAULT_SEND_TIMEOUT,
                                  self.config.read_timeout or DEFAULT_READ_TIMEOUT)
        local node = master.ip .. ":" .. tostring(master.port)
        local ok, err = connect_with_pool(redis_client, master.ip, master.port, self.config)
        if ok then
            local _, auth_err = check_auth_with_retry(self, redis_client)
            if auth_err then
                redis_client:close()
                err = auth_err

            else
                _, err = redis_client[cmd](redis_client, key, ...)
                release_connection(redis_client, self.config)
            end
        end
        if err then
            table_insert(errors, node .. " " .. tostring(err))
        end
    end

    if #errors > 0 then
        return nil, "failed on " .. #errors .. " master(s): " .. table_concat(errors, "; ")
    end
    return true, nil
end

-- A pipeline result holds { false, message } for a command that Redis rejected.
-- A string, or a string inside an array, is a value that a caller stored: it must
-- not be read as a redirect or a cluster failure, or a stored value could send the
-- client to another host.
local function pipeline_error(result)
    if type(result) == "table" and result[1] == false
       and type(result[2]) == "string" then
        return result[2]
    end
end


local function construct_final_pipeline_resp(self, node_res_map, node_req_map)
    --construct final result with origin index
    local finalret = {}
    for k, v in pairs(node_res_map) do
        local reqs = node_req_map[k].reqs
        local res = v
        local need_to_fetch_slots = true
        local limited = false
        for i = 1, #reqs do
            -- Read a redirect from the error reply only. A value in the reply is
            -- caller data, not a signal.
            local reply_err = pipeline_error(res[i])
            local ask_host, ask_port = parse_ask_signal(reply_err)
            if ask_host ~= nil and ask_port ~= nil then
                ngx_log(NGX_DEBUG, "handle ask signal for cmd:", reqs[i]["cmd"], " key:", reqs[i]["key"], " target host:", ask_host, " target port:", ask_port)
                local askres, err = handle_command_with_retry(self, ask_host, ask_port, true, reqs[i]["cmd"], reqs[i]["key"], unpack(reqs[i]["args"]))
                if err then
                    return nil, err
                else
                    finalret[reqs[i].origin_index] = askres
                end
            elseif has_moved_signal(reply_err) then
                ngx_log(NGX_DEBUG, "handle moved signal for cmd:", reqs[i]["cmd"], " key:", reqs[i]["key"])
                local answerer = node_req_map[k].answerer
                local moved = parse_moved(reply_err, answerer and answerer.ip)
                if need_to_fetch_slots then
                    -- if there is multiple signal for moved, we just need to fetch slot cache once, and do retry.
                    -- patch (e): the walk starts at the node that sent the MOVED
                    local refreshed, refresh_err = self:refresh_slots({
                        reason = "moved", moved = moved, answerer = answerer,
                    })
                    limited = not refreshed and refresh_err == LIMITED
                    need_to_fetch_slots = false
                end
                -- the limiter refused a walk: go straight to the MOVED target, as a
                -- single command does. Only while the map is the one the group
                -- was routed by: a queued reply is older than a map installed
                -- since, and the new map decides.
                local target_ip, target_port
                if limited and moved and maps[self.config.name] == node_req_map[k].map then
                    target_ip, target_port = moved.host, moved.port
                end
                local movedres, err = handle_command_with_retry(self, target_ip, target_port, false, reqs[i]["cmd"], reqs[i]["key"], unpack(reqs[i]["args"]))
                if err then
                    return nil, err
                else
                    finalret[reqs[i].origin_index] = movedres
                end
            else
                finalret[reqs[i].origin_index] = res[i]
            end
        end
    end
    return finalret
end


-- patch (e): the cluster-level code of a pipeline's replies, by the classifier of
-- single commands (the code followed by a space or the end of the text, or the
-- script wrapper). CLUSTERDOWN wins over the others.
local function pipeline_cluster_code(res)
    local found
    for i = 1, #res do
        local code = cluster_code(pipeline_error(res[i]))
        if code == "CLUSTERDOWN" then
            ngx_log(NGX_INFO, pipeline_error(res[i]))
            return code
        end
        found = found or code
    end
    return found
end


function _M.init_pipeline(self)
    self._reqs = {}
end


-- Send pre-built requests to the nodes that own their keys. Return the results in the
-- order of `reqs`. This function does not touch `self._reqs`, so a caller can use it
-- while another coroutine uses the same instance.
local function run_requests(self, reqs)
    local config = self.config

    -- patch (e): a hint says another worker saw a change: fetch first
    sync_before_route(self)

    -- patch (e): one map for the whole pipeline: the grouping, the magic seed
    -- and every group's connect and hostname retry use it, across the network
    -- waits of the groups before them. Follow-ups for MOVED and ASK replies go
    -- through handle_command_with_retry, which reads the map afresh.
    local M = maps[config.name]
    if M == nil then
        self:refresh_slots({ reason = "map" })
        return nil, "not slots information present, nginx might have never successfully executed cluster(\"slots\")"
    end
    local slots = M.slots
    local with_host = M.with_host

    local node_res_map = {}
    local node_req_map = {}

    --construct req to real node mapping
    for i = 1, #reqs do
        -- Because we will forward req to different nodes, so the result will not be the origin order,
        -- we need to record the original index and finally we can construct the result with origin order
        reqs[i].origin_index = i
        local key = reqs[i].key
        -- commit_pipeline builds its requests without a slot, so keep the lookup
        -- for that path.
        local slot = reqs[i].slot or redis_slot(normalize_key(key))
        if slots[slot] == nil then
            self:refresh_slots({ reason = "map" })
            return nil, "not slots information present, nginx might have never successfully executed cluster(\"slots\")"
        end
        local slot_item = slots[slot]

        local node = slot_item.serv_list[1].ip .. tostring(slot_item.serv_list[1].port)
        if not node_req_map[node] then
            node_req_map[node] = { serv_list = slot_item.serv_list, reqs = {}, map = M }
            node_res_map[node] = {}
        end
        local ins_req = node_req_map[node].reqs
        ins_req[#ins_req + 1] = reqs[i]
    end

    local magic_random_seed = generate_magic_seed(M)

    for k, v in pairs(node_req_map) do
        local node_reqs = v.reqs

        local ip, port, slave
        local redis_client
        local ok, errors = nil, {}
        -- Redis 7: try IP first and then hostname as IP does not suffer from stale DNS cache
        local tries = with_host and 2 or 1
        for i = 1, tries do
            local err
            ip, port, slave, err = pick_node(self, v.serv_list, nil, magic_random_seed, i, with_host)
            if err then
                table_insert(errors, err)
                self:refresh_slots({ reason = "map" })
                return nil, table_concat(errors, ",")
            end

            redis_client = redis:new()
            redis_client:set_timeouts(config.connect_timeout or DEFAULT_CONNECTION_TIMEOUT,
                                      config.send_timeout or DEFAULT_SEND_TIMEOUT,
                                      config.read_timeout or DEFAULT_READ_TIMEOUT)
            ok, err = connect_with_pool(redis_client, ip, port, self.config)
            if ok then break end
            note_node_failed(self, ip, port)
            table_insert(errors, ip .. ":" .. port .. " " .. err)
        end
        if not ok then
            self:refresh_slots({ reason = "conn" })
            return nil, "failed to connect, err: " .. table_concat(errors, ",")
        end

        -- patch (e): the node that sends a MOVED starts the walk that follows it
        v.answerer = { ip = ip, port = port }

        local _, auth_err = check_auth_with_retry(self, redis_client)
        if auth_err then
            redis_client:close()
            if not is_auth_rejected(auth_err) then
                note_node_failed(self, ip, port)
                self:refresh_slots({ reason = "conn" })
            end
            return nil, auth_err
        end

        if slave then
            --set readonly
            local ok, err = redis_client:readonly()
            if not ok then
                redis_client:close()
                refresh_after_setup_failure(self, ip, port, ok, err)
                return nil, err
            end
        end

        redis_client:init_pipeline()
        for i = 1, #node_reqs do
            local req = node_reqs[i]
            if #req.args > 0 then
                if req.cmd == "eval" or req.cmd == "evalsha" then
                    redis_client[req.cmd](redis_client, unpack(req.args))
                else
                    redis_client[req.cmd](redis_client, req.key, unpack(req.args))
                end
            else
                redis_client[req.cmd](redis_client, req.key)
            end
        end
        local res, err = redis_client:commit_pipeline()
        if err then
            redis_client:close()
            note_node_failed(self, ip, port)
            -- There might be node fail, we should also refresh slot cache
            self:refresh_slots({ reason = "conn" })
            return nil, err .. " return from " .. tostring(ip) .. ":" .. tostring(port)
        end

        local code = pipeline_cluster_code(res)
        if code == "CLUSTERDOWN" then
            redis_client:close()
            self:refresh_slots({ reason = "cluster" })
            return nil, "Cannot executing pipeline command, cluster status is failed!"
        elseif code then
            -- LOADING, MASTERDOWN, READONLY, TRYAGAIN: the map may be stale. The
            -- replies are the caller's to read, as for a pipeline's other errors.
            redis_client:close()
            self:refresh_slots({ reason = "cluster" })
        else
            -- only put back to connection pool when there are not errors
            release_connection(redis_client, config)
        end

        node_res_map[k] = res
    end

    --construct final result with origin index
    local final_res, err = construct_final_pipeline_resp(self, node_res_map, node_req_map)
    if not err then
        return final_res
    else
        return nil, err .. " failed to construct final pipeline result "
    end
end


local function group_keys_by_slot(keys)
    local groups = {}
    local order = {}

    for i = 1, #keys do
        local slot = redis_slot(normalize_key(keys[i]))
        local group = groups[slot]
        if not group then
            group = new_tab(2, 0)
            groups[slot] = group
            order[#order + 1] = slot
        end
        group[#group + 1] = { index = i, key = keys[i] }
    end

    return order, groups
end


-- Build one request for each slot. Each request holds the first key of the slot
-- and the remaining keys of that slot.
local function build_slot_requests(cmd, order, groups)
    local reqs = new_tab(#order, 0)

    for i = 1, #order do
        local slot = order[i]
        local group = groups[slot]
        local args = new_tab(#group - 1, 0)
        for j = 2, #group do
            args[j - 1] = group[j].key
        end
        -- The slot is known here. Carrying it spares run_requests a second hash
        -- tag parse and CRC16 pass over the same key.
        reqs[i] = { cmd = cmd, key = group[1].key, args = args, slot = slot }
    end

    return reqs
end


-- True when all keys land in one slot. Check before grouping: the common case
-- is a batch of related keys, and grouping builds a record for every key.
local function keys_share_one_slot(keys)
    if #keys < 2 then
        return true
    end

    local slot = redis_slot(normalize_key(keys[1]))
    for i = 2, #keys do
        if redis_slot(normalize_key(keys[i])) ~= slot then
            return false
        end
    end

    return true
end


-- MGET-like commands: the reply is one value for each key, in the order of the
-- keys. Send one part for each slot, then put the values back in that order.
local function split_array_command(self, cmd, keys)
    if keys_share_one_slot(keys) then
        return handle_command_with_retry(self, nil, nil, false, cmd, unpack(keys))
    end

    local order, groups = group_keys_by_slot(keys)

    ngx_log(NGX_DEBUG, "split ", cmd, ": ", #keys, " keys in ", #order, " slots")

    local results, err = run_requests(self, build_slot_requests(cmd, order, groups))
    if not results then
        return nil, err
    end

    local values = new_tab(#keys, 0)
    for i = 1, #order do
        local group = groups[order[i]]
        local part = results[i]
        local part_err = pipeline_error(part)
        if part_err then
            return nil, cmd .. " failed for slot " .. order[i] .. ": " .. tostring(part_err)
        end

        if type(part) ~= "table" then
            return nil, "unexpected " .. cmd .. " reply for slot " .. order[i]
        end

        for j = 1, #group do
            values[group[j].index] = part[j]
        end
    end

    return values
end


-- DEL-like commands: the reply is a count. Send one part for each slot and add
-- the counts.
local function split_sum_command(self, cmd, keys)
    if keys_share_one_slot(keys) then
        return handle_command_with_retry(self, nil, nil, false, cmd, unpack(keys))
    end

    local order, groups = group_keys_by_slot(keys)

    ngx_log(NGX_DEBUG, "split ", cmd, ": ", #keys, " keys in ", #order, " slots")

    local results, err = run_requests(self, build_slot_requests(cmd, order, groups))
    if not results then
        return nil, err
    end

    local total = 0
    for i = 1, #order do
        local count = results[i]
        local count_err = pipeline_error(count)
        if count_err then
            return nil, cmd .. " failed for slot " .. order[i] .. ": " .. tostring(count_err)
        end

        if type(count) ~= "number" then
            return nil, "unexpected " .. cmd .. " reply for slot " .. order[i]
        end

        total = total + count
    end

    return total
end


-- Validate the arguments and return the keys that take part in the slot check.
-- A nil argument is an error: `{ ... }` truncates at the first hole, so a length
-- check on the table cannot see it.
local function collect_command_keys(cmd, spec, key, ...)
    local rest = select("#", ...)
    local nargs = key == nil and rest or rest + 1
    local args = { key, ... }
    local step = spec.keys == "stride2" and 2 or 1

    if spec.args then
        if nargs ~= spec.args then
            return nil, "wrong number of arguments for '" .. cmd .. "' command"
        end
    elseif nargs == 0 or nargs % step ~= 0 then
        return nil, "wrong number of arguments for '" .. cmd .. "' command"
    end
    for i = 1, nargs do
        if args[i] == nil then
            return nil, "nil argument for '" .. cmd .. "' command"
        end
    end

    if spec.keys == "stride2" then
        local keys = new_tab(math.ceil(nargs / 2), 0)
        for i = 1, nargs, 2 do
            keys[#keys + 1] = args[i]
        end

        return keys
    end

    -- SMOVE takes two keys and a member.
    if spec.keys == "first2" then
        local keys = new_tab(2, 0)
        keys[1] = args[1]
        keys[2] = args[2]

        return keys
    end

    return args
end


-- A command that cannot be split only works when all of its keys share a slot.
local function check_keys_in_one_slot(cmd, keys)
    if keys_share_one_slot(keys) then
        return true
    end

    return nil, "command '" .. cmd .. "' needs all keys in one slot; " ..
                "use a hash tag or split the call"
end


-- A cluster-wide SCAN uses a cursor with four parts: the index of the master to
-- visit, the number of masters seen when the iteration started, a fingerprint of
-- that master list, and the cursor of that master. "0" means that the whole
-- iteration is complete.
local SCAN_CURSOR_PATTERN = "^(%d+):(%d+):(%d+):(%d+)$"

-- One scan_all call stops when it reaches the key budget or the round-trip cap,
-- whichever comes first, so a sparse MATCH cannot scan the whole keyspace.
local SCAN_ALL_DEFAULT_COUNT = 100
local SCAN_ALL_MAX_ROUNDS = 16


local function scan_master_list(self)
    -- patch (e): the master list of one map, taken once
    local M = maps[self.config.name]
    if not M or #M.masters == 0 then
        local ok, err = self:init_slots()
        if not ok then
            return nil, err
        end

        M = maps[self.config.name]
        if not M or #M.masters == 0 then
            return nil, "no master nodes in the slot cache"
        end
    end
    local list = M.masters

    -- One master can own several slot ranges, so the list can hold duplicates.
    local seen = {}
    local masters = new_tab(#list, 0)
    for i = 1, #list do
        local node = list[i]
        local id = tostring(node.ip) .. ":" .. tostring(node.port)
        if not seen[id] then
            seen[id] = true
            masters[#masters + 1] = node
        end
    end

    -- Sort by address. The index in a cursor keeps its meaning when CLUSTER SLOTS
    -- returns the same nodes in a different order.
    table.sort(masters, function(a, b)
        local ka = tostring(a.ip) .. ":" .. tostring(a.port)
        local kb = tostring(b.ip) .. ":" .. tostring(b.port)
        return ka < kb
    end)

    return masters
end


-- A fingerprint of the sorted master list. The cursor carries it, so a changed
-- set of masters with the same count is detected as well.
local function scan_master_fingerprint(masters)
    local ids = new_tab(#masters, 0)
    for i = 1, #masters do
        ids[i] = tostring(masters[i].ip) .. ":" .. tostring(masters[i].port)
    end

    return ngx.crc32_long(table_concat(ids, ","))
end


-- SCAN on one master. This path cannot use handle_command_with_retry, because
-- that function uses the cursor as the routing key.
local function scan_one_master(self, master, cursor, ...)
    local config = self.config
    local redis_client = redis:new()
    redis_client:set_timeouts(config.connect_timeout or DEFAULT_CONNECTION_TIMEOUT,
                              config.send_timeout or DEFAULT_SEND_TIMEOUT,
                              config.read_timeout or DEFAULT_READ_TIMEOUT)

    local ok, err = connect_with_pool(redis_client, master.ip, master.port, config)
    if not ok then
        -- The cached master list can still name a node that failed over. Every
        -- other command path refreshes the slot cache on a connection error.
        note_node_failed(self, master.ip, master.port)
        self:refresh_slots({ reason = "conn" })
        return nil, "failed to connect to " .. tostring(master.ip) .. ":" ..
                    tostring(master.port) .. ": " .. tostring(err)
    end

    local _, auth_err = check_auth_with_retry(self, redis_client)
    if auth_err then
        redis_client:close()
        return nil, auth_err
    end

    local res, scan_err = redis_client:scan(cursor, ...)
    if not res then
        -- `nil` is a socket or connection error. `false` is a reply from Redis: a
        -- cluster level error still means the topology may be stale, but a
        -- rejected command does not justify a walk over the address list.
        if res == nil or is_cluster_level_error(scan_err) then
            redis_client:close()
            self:refresh_slots({ reason = res == nil and "conn" or "cluster" })
        else
            -- The connection answered, so it is healthy. Return it to the pool.
            release_connection(redis_client, config)
        end

        return nil, scan_err
    end

    release_connection(redis_client, config)

    return res
end


-- Return the COUNT option of SCAN, so one call does not return the keys of many
-- masters at the same time. The options are pairs of a keyword and a value, so
-- walk them in pairs: a MATCH value that reads "COUNT" is a value, not a keyword.
-- An unusable COUNT is an error: a silent fall back to the default page size
-- hides a caller mistake.
local function scan_count(...)
    local total = select("#", ...)
    local i = 1

    while i + 1 <= total do
        local option = select(i, ...)
        if type(option) ~= "string" then
            return nil
        end

        local value = select(i + 1, ...)
        if string.upper(option) == "COUNT" then
            local count = tonumber(value)
            if not count then
                return nil, "COUNT needs a number, got " .. tostring(value)
            end

            return count
        end

        i = i + 2
    end
end


local function _do_cmd(self, raw_cmd, key, ...)
    -- Redis takes a command name in any case, and the metatable builds a method
    -- for any field name, so red:DEL(...) reaches here too. The tables below
    -- hold lower case names: normalize once, or an upper case call skips the
    -- slot check, the split and the blocklist.
    local cmd = string.lower(raw_cmd)

    if cluster_invalid_cmds[cmd] == true then
        return nil, "command not supported"
    end

    local spec = multi_key_cmds[cmd]
    local keys

    if spec then
        local kerr
        keys, kerr = collect_command_keys(cmd, spec, key, ...)
        if not keys then
            return nil, kerr
        end
    end

    local _reqs = rawget(self, "_reqs")
    if _reqs then
        if spec and not check_keys_in_one_slot(cmd, keys) then
            return nil, "command '" .. cmd .. "' needs one slot inside a pipeline; " ..
                        "call it directly or use a hash tag"
        end

        local args = { ... }
        local t = { cmd = cmd, key = key, args = args }
        table_insert(_reqs, t)
        return
    end

    if spec then
        if spec.split then
            if spec.combine == "array" then
                return split_array_command(self, cmd, keys)
            end

            return split_sum_command(self, cmd, keys)
        end

        local ok, err = check_keys_in_one_slot(cmd, keys)
        if not ok then
            return nil, err
        end
    end

    if cmds_for_all_master[cmd] then
        return _do_cmd_master(self, cmd, key, ...)
    end

    local res, err = handle_command_with_retry(self, nil, nil, false, cmd, key, ...)
    return res, err
end


function _M.commit_pipeline(self)
    local _reqs = rawget(self, "_reqs")

    if not _reqs or #_reqs == 0 then return nil, "no pipeline"
    end

    self._reqs = nil

    return run_requests(self, _reqs)
end


function _M.cancel_pipeline(self)
    self._reqs = nil
end


--- Scan every master of the cluster.
-- Pass the same options on every call, as with the Redis SCAN command. The
-- result has the same shape as the single-node `scan`: `{ cursor, keys }`.
--
-- One call is bounded: it returns after `COUNT` keys (default 100) or after 16
-- SCAN round trips, whichever comes first. Call again until the cursor is "0".
-- @tparam string|number cursor The cursor of the previous call, or "0" to start.
-- @treturn table|nil `{ cursor, keys }`. `cursor` is `"0"` at the end.
-- @treturn string|nil The error message. On a failure the first value is nil.
function _M.scan_all(self, cursor, ...)
    -- patch (e): a hint says another worker saw a change: fetch first, or a
    -- worker that only scans keeps asking a demoted primary
    sync_before_route(self)

    local masters, err = scan_master_list(self)
    if not masters then
        return nil, err
    end

    local total = #masters
    local fingerprint = scan_master_fingerprint(masters)
    local index, node_cursor

    if cursor == "0" or cursor == 0 then
        index, node_cursor = 1, "0"
    else
        local i, seen_total, seen_fingerprint, node =
            string.match(tostring(cursor), SCAN_CURSOR_PATTERN)
        if not i then
            return nil, "invalid scan cursor: " .. tostring(cursor)
        end

        i, seen_total = tonumber(i), tonumber(seen_total)
        -- The pattern captures the fingerprint as a string; the current one is a number.
        if seen_total ~= total or seen_fingerprint ~= tostring(fingerprint) then
            return nil, "scan cursor is stale: the set of masters changed; " ..
                       "restart with cursor 0"
        end

        if i < 1 or i > total then
            return nil, "invalid scan cursor: " .. tostring(cursor)
        end

        index, node_cursor = i, node
    end

    local budget, budget_err = scan_count(...)
    if budget_err then
        return nil, budget_err
    end
    budget = budget or SCAN_ALL_DEFAULT_COUNT

    local keys = {}
    local rounds = 0

    while index <= total do
        rounds = rounds + 1
        local res, scan_err = scan_one_master(self, masters[index], node_cursor, ...)
        if not res then
            return nil, scan_err
        end

        node_cursor = tostring(res[1])
        local page = res[2] or {}
        for i = 1, #page do
            keys[#keys + 1] = page[i]
        end

        if node_cursor == "0" then
            index = index + 1
            node_cursor = "0"
        end

        if #keys >= budget or rounds >= SCAN_ALL_MAX_ROUNDS then
            break
        end
    end

    if index > total then
        return { "0", keys }, nil
    end

    return { index .. ":" .. total .. ":" .. fingerprint .. ":" .. node_cursor, keys }, nil
end


--- The library returns each connection to the pool after its command.
-- This method exists so that a caller can use one code path for a single-node
-- client and a cluster client.
function _M.set_keepalive(self)
    ngx_log(NGX_DEBUG, "set_keepalive() is a no-op on a cluster client")
    return 1
end


--- Drop a pipeline that the caller started and abandoned.
-- A multi-key command that spans slots is rejected when it is queued, so it does
-- not add a request. Check the return value of every queued call: `commit_pipeline`
-- returns one result for each request that was queued.
-- Pooled connections stay open: the library releases each connection after its
-- command.
function _M.close(self)
    ngx_log(NGX_DEBUG, "close() does not close pooled cluster connections")
    if rawget(self, "_reqs") then
        self._reqs = nil
    end

    return 1
end


--- Return the number of times the current connection was reused.
-- A cluster client keeps one pool for each node, so it cannot answer this for a
-- single connection. Zero tells the caller not to skip the first command.
function _M.get_reused_times(self)
    return 0
end


--- Convert a flat array of field and value pairs to a table.
-- resty.redis provides this helper. The cluster client needs its own copy,
-- because it does not inherit from resty.redis.
function _M.array_to_hash(self, t)
    local n = #t
    local h = new_tab(0, n / 2)
    for i = 1, n, 2 do
        h[t[i]] = t[i + 1]
    end

    return h
end


local function _do_eval_cmd(self, cmd, ...)
--[[
eval command usage:
eval(script, 1, key, arg1, arg2 ...)
eval(script, 0, arg1, arg2 ...)
]]
    local args = {...}
    local keys_num = args[2]
    if type(keys_num) ~= "number" then
        return nil, "Cannot execute eval without keys number"
    end
    if keys_num > 1 then
        -- Allow several keys when all of them hash to one slot; route by the first.
        local keys = {}
        for i = 1, keys_num do
            local k = args[2 + i]
            if k == nil then
                return nil, "Cannot execute eval: fewer keys than the keys number"
            end
            keys[i] = k
        end
        if not keys_share_one_slot(keys) then
            return nil, "Cannot execute eval with keys in different slots for redis cluster"
        end
    end
    local key = args[3] or "no_key"
    return _do_cmd(self, cmd, key, ...)
end

-- dynamic cmd
setmetatable(_M, {
    __index = function(_, cmd)
        local method =
        function(self, ...)
            -- A command name is matched without regard to case, so EVAL must take
            -- this path too. _do_eval_cmd and _do_cmd compare the lower case name.
            local lower = string.lower(cmd)
            if lower == "eval" or lower == "evalsha" then
                return _do_eval_cmd(self, lower, ...)
            else
                return _do_cmd(self, cmd, ...)
            end
        end

        -- cache the lazily generated method in our
        -- module table
        _M[cmd] = method
        return method
    end
})

return _M
