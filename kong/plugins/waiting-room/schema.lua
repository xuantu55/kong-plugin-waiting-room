local typedefs = require "kong.db.schema.typedefs"
local kong_redis_schema = require "kong.tools.redis.schema"

local PLUGIN_NAME = "waiting-room"
local MAX_RETENTION_SECONDS = 86400

-- Fields removed in 3.2 stay in the schema as deprecated no-ops until 2.0 so
-- stored and deck-exported configurations keep loading. Types, defaults and
-- ranges are the old ones. Kong logs a deprecation warning when a value
-- differs from old_default (always, for fields that never had a default);
-- the runtime ignores the values.
local PAYLOAD_NOTE = "Deprecated, ignored (payload cache removed in 3.2)."
local PACING_NOTE = "Deprecated, ignored (queue-token pacing removed in 3.2)."
local REMOVED_FIELDS = {
  { "redis_blocking_pool_size", { type = "integer", default = 0, between = { 0, 100000 },
      description = "Deprecated, ignored (server_wait BLPOP pool, removed in 3.2)." } },
  { "queue_state_publish_enabled", { type = "boolean", default = true,
      description = "Deprecated, ignored (queue-state Pub/Sub removed in 3.2)." } },
  { "grant_batch_size", { type = "integer", default = 3, between = { 1, 100 },
      description = "Deprecated, ignored (grants per release follow the V7 scripts)." } },
  { "queue_token_pacing_enabled", { type = "boolean", default = false,
      description = "Deprecated, ignored (queue-token pacing removed in 3.2). true is rejected." } },
  { "queue_token_pacing_min_delay", { type = "number", default = 0.1, between = { 0.01, 10.0 },
      description = PACING_NOTE } },
  { "queue_token_pacing_max_delay", { type = "number", default = 0.25, between = { 0.05, 10.0 },
      description = PACING_NOTE } },
  { "queue_token_pacing_safety_margin", { type = "integer", default = 0, between = { 0, 1000 },
      description = PACING_NOTE } },
  { "payload_cache_enabled", { type = "boolean", default = false,
      description = "Deprecated, ignored (payload cache removed in 3.2). true is rejected." } },
  { "payload_cache_include_sensitive_headers", { type = "boolean", default = false, description = PAYLOAD_NOTE } },
  { "payload_cache_header_allowlist", { type = "array", elements = { type = "string" }, description = PAYLOAD_NOTE } },
  { "payload_cache_header_denylist", { type = "array", elements = { type = "string" }, description = PAYLOAD_NOTE } },
  { "payload_cache_redis_host", { type = "string", description = PAYLOAD_NOTE } },
  { "payload_cache_redis_port", { type = "integer", default = 6379, description = PAYLOAD_NOTE } },
  { "payload_cache_redis_username", { type = "string", description = PAYLOAD_NOTE } },
  { "payload_cache_redis_password", { type = "string", encrypted = true, referenceable = true, description = PAYLOAD_NOTE } },
  { "payload_cache_redis_database", { type = "integer", default = 0, description = PAYLOAD_NOTE } },
  { "payload_cache_redis_timeout", { type = "integer", default = 0, between = { 0, 60000 }, description = PAYLOAD_NOTE } },
  { "payload_cache_redis_pool_size", { type = "integer", default = 0, between = { 0, 100000 }, description = PAYLOAD_NOTE } },
  { "payload_cache_redis_pool_backlog", { type = "integer", default = 0, between = { 0, 100000 }, description = PAYLOAD_NOTE } },
  { "payload_cache_redis_keepalive_timeout", { type = "integer", default = 0, between = { 0, 3600000 }, description = PAYLOAD_NOTE } },
  { "payload_cache_redis_ssl", { type = "boolean", description = PAYLOAD_NOTE } },
  { "payload_cache_redis_ssl_verify", { type = "boolean", description = PAYLOAD_NOTE } },
  { "payload_cache_redis_server_name", { type = "string", description = PAYLOAD_NOTE } },
  { "payload_cache_max_size", { type = "integer", default = 10485760, between = { 1, 104857600 }, description = PAYLOAD_NOTE } },
  { "payload_cache_chunk_size", { type = "integer", default = 131072, between = { 1024, 1048576 }, description = PAYLOAD_NOTE } },
  { "payload_cache_max_chunks", { type = "integer", default = 512, between = { 1, 10000 }, description = PAYLOAD_NOTE } },
  { "payload_cache_metadata_max_size", { type = "integer", default = 65536, between = { 1024, 1048576 }, description = PAYLOAD_NOTE } },
  { "payload_cache_refresh_interval", { type = "number", default = 30, between = { 1, 3600 }, description = PAYLOAD_NOTE } },
}

local function has_config_value(value)
  return value ~= nil and value ~= ngx.null and value ~= ""
end

local function redis_section(config)
  local section = config and config.redis
  if type(section) ~= "table" then
    return {}
  end
  return section
end

local function redis_mode(config)
  local mode = redis_section(config).mode
  if not has_config_value(mode) then
    return "standalone"
  end
  return mode
end

local QUEUE_TOKEN_KEY_ID_PATTERN = "^[A-Za-z0-9_-]+$"

local function is_vault_reference(value)
  if type(value) ~= "string" then
    return false
  end
  local ok, vault = pcall(require, "kong.vault")
  if ok and type(vault) == "table" and type(vault.is_reference) == "function" then
    local ref_ok, is_ref = pcall(vault.is_reference, value)
    if ref_ok and is_ref then
      return true
    end
  end
  return value:sub(1, 9) == "{vault://"
end

local function secret_value_length_ok(secret)
  if is_vault_reference(secret) then
    return true
  end
  return type(secret) == "string" and #secret >= 16
end

local function effective_queue_token_keys(config)
  local configured = config and config.queue_token_keys
  if type(configured) == "table" then
    if #configured > 0 then
      return configured
    end
    return {}
  end
  local keys = {}
  if has_config_value(config and config.queue_token_secret) then
    keys[#keys + 1] = { id = "default", secret = config.queue_token_secret }
  end
  if has_config_value(config and config.queue_token_previous_secret) then
    keys[#keys + 1] = {
      id = "previous",
      secret = config.queue_token_previous_secret,
    }
  end
  return keys
end

local function validate_queue_token_keys(config)
  local keys = config.queue_token_keys
  if keys == nil or keys == ngx.null then
    return true
  end
  if type(keys) ~= "table" then
    return nil, "queue_token_keys must be an array"
  end
  if has_config_value(config.queue_token_secret)
    or has_config_value(config.queue_token_previous_secret) then
    return nil, "queue_token_keys cannot be set together with queue_token_secret or queue_token_previous_secret"
  end
  if #keys == 0 then
    return true
  end
  if #keys > 8 then
    return nil, "queue_token_keys supports at most 8 entries"
  end

  local seen = {}
  for index = 1, #keys do
    local entry = keys[index]
    if type(entry) ~= "table" then
      return nil, "queue_token_keys[" .. index .. "] must be a record"
    end
    local id = entry.id
    if type(id) ~= "string" or #id < 1 or #id > 32
        or not id:match(QUEUE_TOKEN_KEY_ID_PATTERN) then
      return nil, "queue_token_keys[" .. index .. "].id must be 1..32 characters from [A-Za-z0-9_-]"
    end
    if seen[id] then
      return nil, "queue_token_keys contains duplicate id " .. id
    end
    seen[id] = true

    local secret = entry.secret
    if not has_config_value(secret) then
      return nil, "queue_token_keys[" .. index .. "].secret is required"
    end
    if not secret_value_length_ok(secret) then
      return nil, "queue_token_keys[" .. index .. "].secret must be at least 16 characters"
    end
  end
  return true
end

local function validate_cluster_nodes(nodes)
  if nodes == nil or nodes == ngx.null or type(nodes) ~= "table" or #nodes == 0 then
    return nil, "redis.cluster_nodes must contain at least one node when redis.mode is 'cluster'"
  end
  if #nodes > 32 then
    return nil, "redis.cluster_nodes must contain at most 32 nodes"
  end

  local seen = {}
  for index = 1, #nodes do
    local node = nodes[index]
    if type(node) ~= "table" then
      return nil, "redis.cluster_nodes[" .. index .. "] must be an ip/port record"
    end

    local host = node.ip
    if type(host) ~= "string" or host == "" or host:match("^%s*$") then
      return nil, "redis.cluster_nodes[" .. index .. "].ip is required"
    end
    if host:find("[%z\r\n\t]") or host:match("^%s") or host:match("%s$") then
      return nil, "redis.cluster_nodes[" .. index .. "].ip must not contain control or surrounding whitespace"
    end

    local port = node.port
    if port == nil or port == ngx.null then
      port = 6379
    end
    port = tonumber(port)
    if not port or port % 1 ~= 0 or port < 1 or port > 65535 then
      return nil, "redis.cluster_nodes[" .. index .. "].port must be an integer between 1 and 65535"
    end

    local endpoint = host:lower() .. "\0" .. tostring(port)
    if seen[endpoint] then
      return nil, "redis.cluster_nodes contains duplicate endpoint " .. host .. ":" .. port
    end
    seen[endpoint] = true
  end

  return true, nil, seen
end

---
-- Custom validator for the entire config
-- Validates cross-field dependencies:
--   - standalone Redis requires redis_host; Cluster requires explicit seeds
--   - cleanup_batch >= 1
--   - lease_ttl >= 10 seconds minimum
--   - queue/lease retention <= 24 hours (both modes)
--
-- IMPORTANT: This validator is pure - returns only true or nil, err
-- No side effects (logging) during schema validation
--
local function validate_config(config)
  local configured_redis_mode = redis_mode(config)

  local redis = redis_section(config)

  if has_config_value(config.capacity_group) then
    if configured_redis_mode ~= "cluster" then
      return nil, "capacity_group may only be set when redis.mode is 'cluster'"
    end
    if type(config.capacity_group) ~= "string"
      or #config.capacity_group > 128
      or not config.capacity_group:match("^[A-Za-z0-9._-]+$")
    then
      return nil, "capacity_group must be 1..128 characters from [A-Za-z0-9._-]"
    end
  end

  if configured_redis_mode ~= "cluster"
    and type(redis.cluster_nodes) == "table"
    and #redis.cluster_nodes > 0
  then
    return nil, "redis.cluster_nodes may only be set when redis.mode is 'cluster'"
  end

  if configured_redis_mode == "standalone" then
    if not has_config_value(redis.host) then
      return nil, "redis.host is required when redis.mode is 'standalone'"
    end
  elseif configured_redis_mode == "cluster" then
    local seeds_ok, seeds_err = validate_cluster_nodes(redis.cluster_nodes)
    if not seeds_ok then
      return nil, seeds_err
    end
    if has_config_value(redis.host) then
      return nil, "redis.host must not be set when redis.mode is 'cluster'; use redis.cluster_nodes only"
    end
    if (tonumber(redis.database) or 0) ~= 0 then
      return nil, "redis.database must be 0 when redis.mode is 'cluster'"
    end
    if config.fail_policy ~= "fail_closed" then
      return nil, "redis.mode 'cluster' requires fail_policy 'fail_closed'"
    end
    if not has_config_value(redis.password) then
      return nil, "redis.password is required when redis.mode is 'cluster'; use a secret reference"
    end
    if #effective_queue_token_keys(config) == 0 then
      return nil, "queue_token_secret is required for Redis Cluster polling; use a secret reference"
    end
  else
    return nil, "redis.mode must be either 'standalone' or 'cluster'"
  end

  -- Both modes run on V7: the background retention horizon is bounded.
  if config.queue_timeout and config.queue_timeout > MAX_RETENTION_SECONDS then
    return nil, "queue_timeout must be at most 86400 seconds"
  end
  if config.lease_ttl and config.lease_ttl > MAX_RETENTION_SECONDS then
    return nil, "lease_ttl must be at most 86400 seconds"
  end

  -- cleanup_batch must be at least 1
  if config.cleanup_batch and config.cleanup_batch < 1 then
    return nil, "cleanup_batch must be at least 1"
  end

  -- lease_ttl minimum (seconds)
  if config.lease_ttl and config.lease_ttl < 10 then
    return nil, "lease_ttl must be at least 10 seconds"
  end

  -- Queue size validation
  if config.queue_max_size and config.queue_max_size < 1 then
    return nil, "queue_max_size must be at least 1"
  end

  -- Limit validation
  if config.limit and config.limit < 1 then
    return nil, "limit must be at least 1"
  end

  -- include_position and include_eta are forced true in code (the polling
  -- client needs both); reject misleading config to avoid confusion.
  if config.include_position == false then
    return nil, "include_position cannot be false (polling clients need position to track queue progress)"
  end
  if config.include_eta == false then
    return nil, "include_eta cannot be false (polling clients need ETA for retry timing)"
  end

  -- unique_by=header requires header_name
  if config.unique_by == "header" then
    if not config.header_name or config.header_name == "" then
      return nil, "header_name is required when unique_by is 'header'"
    end
  end

  local keys_ok, keys_err = validate_queue_token_keys(config)
  if not keys_ok then
    return nil, keys_err
  end

  local queue_token_secret = config.queue_token_secret
  if queue_token_secret ~= nil and queue_token_secret ~= ngx.null
    and not secret_value_length_ok(queue_token_secret)
  then
    return nil, "queue_token_secret must be at least 16 characters"
  end
  local queue_token_previous_secret = config.queue_token_previous_secret
  if queue_token_previous_secret and queue_token_previous_secret ~= ngx.null
    and queue_token_previous_secret ~= ""
    and not secret_value_length_ok(queue_token_previous_secret) then
    return nil, "queue_token_previous_secret must be at least 16 characters when set"
  end

  if has_config_value(config.queue_token_previous_secret)
      and not has_config_value(config.queue_token_secret)
      and (config.queue_token_keys == nil or config.queue_token_keys == ngx.null) then
    return nil, "queue_token_previous_secret requires queue_token_secret when queue_token_keys is unset"
  end

  if #effective_queue_token_keys(config) == 0 then
    return nil, "queue_token_secret is required for polling; use queue_token_keys or queue_token_secret"
  end

  if config.adaptive_retry_after_min and config.adaptive_retry_after_max
    and config.adaptive_retry_after_min > config.adaptive_retry_after_max then
    return nil, "adaptive_retry_after_min must be <= adaptive_retry_after_max"
  end

  local idle_timeout = config.polling_idle_timeout or 210
  local safety_margin = config.poll_hint_idle_safety_margin or 0.5
  if safety_margin >= idle_timeout then
    return nil, "poll_hint_idle_safety_margin must be smaller than polling_idle_timeout"
  end
  if config.fifo_mode == "strict" and config.claim_window and config.claim_window > 1 then
    return nil, "fifo_mode 'strict' requires claim_window to be 0 or 1"
  end

  -- Removed features must not be silently ignored: a config that turned one
  -- on would otherwise run without it.
  if config.queue_token_pacing_enabled == true then
    return nil, "queue_token_pacing_enabled was removed in 3.2: queue-token pacing no longer exists; delete the field or set it to false"
  end
  if config.payload_cache_enabled == true then
    return nil, "payload_cache_enabled was removed in 3.2: the payload cache no longer exists; delete the field or set it to false"
  end

  return true
end

local schema = {
  name = PLUGIN_NAME,
  fields = {
    { consumer = typedefs.no_consumer },
    { protocols = typedefs.protocols_http },
    { config = {
        type = "record",
        custom_validator = validate_config,
        fields = {
          -- Concurrent limiting settings
          { limit = {
              type = "integer",
              default = 100,
              description = "Maximum concurrent requests allowed before queueing"
            }},
          { lease_ttl = {
              type = "integer",
              default = 30,
              description = "Lease TTL in seconds: how long a slot survives a crashed worker or an abandoned release. In every Redis mode a running request's lease is renewed every lease_ttl/3, so requests may run longer than lease_ttl. Minimum 10s."
            }},
          { lease_max_age = {
              type = "integer",
              default = 900,
              between = { 0, 86400 },
              description = "Maximum lease age in seconds: renewal stops this long after admission and the slot is freed within lease_ttl, even if the request is still running or never reaches the plugin's log phase. 0 = renew until the request ends. Must exceed the longest upstream timeout in use on the route; longer requests lose their slot count."
            }},

          -- Queue settings
          { queue_max_size = {
              type = "integer",
              default = 1000,
              between = { 1, 1000000 },
              description = "Maximum number of requests accepted into the waiting-room queue."
            }},
          { queue_timeout = {
              type = "integer",
              default = 120,
              description = "Maximum time (seconds) a request can stay in queue: entries older than this are removed by cleanup. Idle detection for abandoned polling clients uses polling_idle_timeout."
            }},
          -- Wait mode
          { wait_mode = {
              type = "string",
              default = "polling",
              one_of = { "polling" },
              description = "Queued requests get 429 immediately and poll with their queue token. The only value since 3.2 ('server_wait' was removed); kept so existing configurations load."
            }},
          -- Response customization
          { waiting_status_code = {
              type = "integer",
              default = 429,
              between = { 400, 599 },
              description = "HTTP status code for queued requests"
            }},
          { waiting_message = {
              type = "string",
              default = "Request queued. Please wait.",
              description = "Message shown to queued requests"
            }},
          { include_position = {
              type = "boolean",
              default = true,
              description = "Include queue position in response"
            }},
          { include_eta = {
              type = "boolean",
              default = true,
              description = "Include estimated wait time in response"
            }},
          { include_metrics = {
              type = "boolean",
              default = false,
              description = "Include diagnostic state headers (X-Inflight, X-Queue-Size, X-Limit). Prefer Prometheus/Grafana for monitoring."
            }},

          { retry_after = {
              type = "number",
              default = 2,
              between = { 0.1, 300 },
              description = "Queued-response poll hint in seconds. Retry-After is rounded up to integer seconds; fractional values are exposed through X-Poll-After. In polling mode the effective hint is capped below polling_idle_timeout. This is not an ETA or backend duration."
            }},
          { polling_idle_timeout = {
              type = "number",
              default = 210,
              between = { 1, 300 },
              description = "Idle timeout (seconds) for polling mode. If a queued client stops polling for this duration, it is considered abandoned and evicted from queue. The 210s default preserves active queue members across the bounded Redis failover/recovery window with scheduling headroom; lowering it trades outage continuity for faster abandoned-client cleanup."
            }},
          { poll_hint_idle_safety_margin = {
              type = "number",
              default = 0.5,
              between = { 0.001, 60 },
              description = "Safety margin subtracted from polling_idle_timeout when emitting Retry-After/X-Poll-After hints. Effective poll hints are capped below idle timeout so hinted clients are not falsely treated as abandoned."
            }},
          { enable_adaptive_eta = {
              type = "boolean",
              default = true,
              description = "Use completed slot lifetimes to estimate wait time with capacity-batch rounding. The plugin uses a shared Redis EWMA with local recent-window fallback. If no fresh sample exists, the plugin may use an older real sample with a conservative stale-sample mode; if no real sample has ever been observed, ETA is omitted until the plugin observes backend slot lifetimes."
            }},
          { adaptive_eta_sample_ttl = {
              type = "number",
              default = 30,
              between = { 1, 3600 },
              description = "Maximum age in seconds for completed slot lifetime samples used by ETA. Older samples are ignored so backend/load changes do not produce stale X-Estimated-Wait values."
            }},
          { adaptive_eta_shared_redis_enabled = {
              type = "boolean",
              default = true,
              description = "Store completed slot-lifetime samples as a shared Redis EWMA so all Kong nodes estimate ETA from the same backend signal."
            }},
          { adaptive_eta_ewma_alpha = {
              type = "number",
              default = 0.2,
              between = { 0.001, 1 },
              description = "EWMA alpha for shared Redis ETA samples. Higher values react faster to backend duration changes; lower values are smoother."
            }},
          { adaptive_eta_cache_ttl = {
              type = "number",
              default = 2,
              between = { 0, 60 },
              description = "Local worker cache TTL in seconds for reading the shared Redis ETA sample. Set to 0 to read Redis on every ETA calculation."
            }},
          { eta_fallback_slot_seconds = {
              type = "number",
              required = false,
              between = { 0.001, 3600 },
              description = "Deprecated for new deployments but retained throughout V4 for compatibility. Optional configured slot-time fallback used only before a usable real ETA sample exists; retry_after remains a separate poll hint."
            }},
          { enable_adaptive_retry_after = {
              type = "boolean",
              default = true,
              description = "Use the adaptive poll-basis estimate and queue position to return a dynamic Retry-After/X-Poll-After hint for queued polling clients. Backward compatible: clients may ignore the hint; retry_after remains the no-sample/static fallback."
            }},
          { adaptive_retry_after_min = {
              type = "number",
              default = 0.5,
              between = { 0.001, 300 },
              description = "Minimum dynamic poll hint in seconds. Values only need to be >0; fractional values are exposed through X-Poll-After while Retry-After remains integer-rounded."
            }},
          { adaptive_retry_after_max = {
              type = "number",
              default = 3,
              between = { 0.1, 300 },
              description = "Maximum dynamic poll hint in seconds. Retry-After is rounded up to integer seconds; X-Poll-After preserves the fractional value."
            }},
          { adaptive_retry_after_factor = {
              type = "number",
              default = 0.4,
              between = { 0.01, 1 },
              description = "Multiplier applied to the poll-basis wait estimate when generating dynamic poll hints. Lower values poll more aggressively near grants; higher values reduce Redis polling load."
            }},
          { adaptive_retry_after_jitter = {
              type = "number",
              default = 0,
              between = { 0, 0.5 },
              description = "Optional backoff-only jitter ratio applied to adaptive poll hints after min/max clamping. 0 disables jitter; 0.1 means 0..+10%. This only spreads client polling cadence and never changes admission correctness."
            }},
          { eta_display_max_multiple = {
              type = "number",
              default = 2.5,
              between = { 1, 20 },
              description = "Deprecated for new deployments but retained throughout V4 for compatibility. Final maximum multiplier between eta.display_seconds and eta.seconds after display-only cushions."
            }},
          { eta_display_processing_hint_max = {
              type = "number",
              default = 5,
              between = { 0, 120 },
              description = "Deprecated for new deployments but retained throughout V4 for compatibility. Maximum extra seconds recent backend slot lifetime contributes to eta.display_seconds; 0 disables this cushion."
            }},
          -- Storage strategy
          { strategy = {
              type = "string",
              default = "redis",
              one_of = { "redis" },
              description = "Storage strategy: Redis (standalone or Cluster, see redis_mode). The only value since 3.2 ('local' was removed); kept so existing configurations load."
            }},
          { fail_policy = {
              type = "string",
              default = "fail_closed",
              one_of = { "fail_open", "fail_closed" },
              description = "Policy when Redis admission or polling checks fail. 'fail_open' admits requests; 'fail_closed' returns 503 to preserve backend protection."
            }},
          { release_retry_enabled = {
              type = "boolean",
              default = false,
              description = "Deprecated, has no effect; removed in 2.0. Every Redis release now goes through a per-worker queue that retries any failure until the lease's own expiry."
            }},
          { release_retry_attempts = {
              type = "integer",
              default = 3,
              between = { 1, 10 },
              description = "Deprecated, has no effect; removed in 2.0. The release queue retries until the lease's own expiry."
            }},
          { release_retry_initial_delay = {
              type = "number",
              default = 0.25,
              between = { 0.01, 10 },
              description = "Deprecated, has no effect; removed in 2.0. The release queue backs off from 0.25 s doubling to 2 s."
            }},
          { release_retry_max_delay = {
              type = "number",
              default = 2,
              between = { 0.05, 30 },
              description = "Deprecated, has no effect; removed in 2.0. The release queue backs off from 0.25 s doubling to 2 s."
            }},
          { capacity_group = {
              type = "string",
              len_min = 1,
              len_max = 128,
              description = "Optional V5 Cluster owner shared by routes protecting one service-wide capacity envelope. Cluster mode remains disabled until the fixed-key transport gate passes."
            }},

          -- Redis configuration (Kong 3.9 redis.tools field names + waiting-room extensions)
          { redis = (function()
              local fields = {}
              for _, field in ipairs(kong_redis_schema.config_schema.fields) do
                fields[#fields + 1] = field
              end
              local extensions = {
                { mode = {
                    type = "string",
                    default = "standalone",
                    one_of = { "standalone", "cluster" },
                    description = "Redis deployment topology. 'standalone' uses host/port; 'cluster' uses cluster_nodes. Both run the same V7 scripts and key layout."
                  }},
                { keepalive_pool_size = {
                    type = "integer",
                    default = 100,
                    between = { 1, 100000 },
                    description = "Redis connection pool size"
                  }},
                { keepalive_backlog = {
                    type = "integer",
                    default = 0,
                    between = { 0, 100000 },
                    description = "Maximum queued Redis connection acquisitions per worker and named pool. 0 uses the effective pool size; it never disables the bound."
                  }},
                { keepalive_timeout = {
                    type = "integer",
                    default = 60000,
                    between = { 1, 3600000 },
                    description = "Redis keepalive timeout in milliseconds"
                  }},
                { cluster_nodes = {
                    type = "array",
                    len_min = 1,
                    len_max = 32,
                    elements = {
                      type = "record",
                      fields = {
                        { ip = {
                            type = "string",
                            required = true,
                            len_min = 1,
                            description = "Redis Cluster node hostname or IP address."
                          }},
                        { port = {
                            type = "integer",
                            required = true,
                            default = 6379,
                            between = { 1, 65535 },
                            description = "Redis Cluster node port."
                          }},
                      },
                    },
                    description = "Bootstrap endpoints for explicit Redis Cluster mode."
                  }},
                { cluster_max_redirections = {
                    type = "integer",
                    default = 5,
                    between = { 1, 16 },
                    description = "Maximum MOVED/ASK redirects and connect attempts for one Redis Cluster call."
                  }},
                { cluster_topology_ttl = {
                    type = "number",
                    default = 60,
                    between = { 1, 300 },
                    description = "DEPRECATED, no effect. Still accepted so existing configurations load."
                  }},
                { circuit_breaker_enabled = {
                    type = "boolean",
                    default = true,
                    description = "Enable a short-lived Redis circuit breaker after repeated Redis transport errors."
                  }},
                { circuit_breaker_error_threshold = {
                    type = "integer",
                    default = 5,
                    between = { 1, 1000 },
                    description = "Number of Redis errors within circuit_breaker_window needed to open the circuit."
                  }},
                { circuit_breaker_window = {
                    type = "number",
                    default = 10,
                    between = { 1, 300 },
                    description = "Rolling error window in seconds for the Redis circuit breaker."
                  }},
                { circuit_breaker_open_ttl = {
                    type = "number",
                    default = 2,
                    between = { 0.1, 60 },
                    description = "Seconds to keep the Redis circuit open before allowing requests to probe Redis again."
                  }},
              }
              for _, field in ipairs(extensions) do
                fields[#fields + 1] = field
              end
              for _, field in ipairs(fields) do
                if field.database then
                  field.database.between = { 0, 100000 }
                end
              end
              return {
                type = "record",
                required = true,
                default = {},
                description = kong_redis_schema.config_schema.description,
                fields = fields,
              }
            end)() },
		          { cleanup_batch = {
	              type = "integer",
	              default = 100,
	              between = { 1, 1000 },
	              description = "Maximum number of stale entries to clean per cleanup operation (minimum 1)"
	            }},
          { claim_window = {
              type = "integer",
              default = 0,
              between = { 0, 100 },
              description = "Number of top queue positions eligible to claim a slot on poll (v3.0 pure poll-claim). 0 means auto: effective_claim_window = min(limit, 100). Higher windows can improve capacity use on high-limit routes but weaken FIFO ordering within the window and must be benchmarked per route."
            }},
          { fifo_mode = {
              type = "string",
              default = "relaxed",
              one_of = { "relaxed", "strict" },
              description = "Polling fairness policy. 'relaxed' uses claim_window for throughput; 'strict' forces effective claim_window=1. Non-FIFO polling-order experiments were removed from the V4 release surface."
            }},

          -- Queue token security. Tokens sign the route-bound queue member and
          -- do not expose raw header/consumer identity because queue members
          -- are hashed first.
          { queue_token_keys = {
              type = "array",
              len_max = 8,
              elements = {
                type = "record",
                fields = {
                  { id = {
                      type = "string",
                      required = true,
                      len_min = 1,
                      len_max = 32,
                      match = QUEUE_TOKEN_KEY_ID_PATTERN,
                      description = "Key id embedded in wr3 tokens (1..32 characters from [A-Za-z0-9_-]). The first entry signs new tokens."
                    }},
                  { secret = {
                      type = "string",
                      required = true,
                      encrypted = true,
                      referenceable = true,
                      description = "HMAC-SHA256 signing secret for this key id."
                    }},
                },
              },
              description = "Ordered signing keys for wr3 queue tokens. When set, queue_token_secret and queue_token_previous_secret must not be set."
            }},
          { queue_token_accept_legacy = {
              type = "boolean",
              default = false,
              description = "When true, accept legacy wr2 (HMAC-SHA1) tokens during rollout. New tokens are always wr3."
            }},
          { queue_token_secret = {
              type = "string",
              encrypted = true,
              referenceable = true,
              description = "Deprecated: use queue_token_keys. Shared secret for signed polling queue tokens when queue_token_keys is empty."
            }},
          { queue_token_previous_secret = {
              type = "string",
              encrypted = true,
              referenceable = true,
              description = "Deprecated: use queue_token_keys. Previous signing secret (id 'previous') when queue_token_keys is empty."
            }},
          { queue_token_ttl = {
              type = "number",
              default = 0,
              between = { 0, 86400 },
              description = "Queue token TTL in seconds. 0 means auto: max(queue_timeout, lease_ttl, polling_idle_timeout)+60, so the token outlives the polling abandonment window. A non-zero value is an explicit operator override and may forfeit outage continuity when set below that window."
            }},
          { queue_token_max_length = {
              type = "integer",
              default = 4096,
              between = { 128, 16384 },
              description = "Maximum issued and accepted signed X-Queue-Token length in bytes. Optional display/near-head enrichment is omitted when needed to keep a compatible token within this boundary; an oversized compatibility payload is not issued."
            }},

          -- Queue identity: per-client dedup to prevent queue monopolization
          -- nil (default): no dedup, each request gets its own queue entry
          -- consumer/header: 1 identity = max 1 queue entry (uniqueness)
          { unique_by = {
              type = "string",
              one_of = { "consumer", "header" },
              description = "Client identity for queue uniqueness. When set, each identity can have at most 1 queue entry. Requires auth plugin for consumer mode."
            }},
          { header_name = {
              type = "string",
              description = "Header name for client identity when unique_by is 'header' (e.g. X-Client-ID)"
            }},
	        },
        shorthand_fields = {
          { redis_mode = {
              type = "string",
              deprecation = {
                replaced_with = { { path = { "redis", "mode" } } },
                message = "waiting-room: config.redis_mode is deprecated, please use config.redis.mode instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { mode = value } }
              end,
            }},
          { redis_host = {
              type = "string",
              deprecation = {
                replaced_with = { { path = { "redis", "host" } } },
                message = "waiting-room: config.redis_host is deprecated, please use config.redis.host instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { host = value } }
              end,
            }},
          { redis_port = {
              type = "integer",
              deprecation = {
                replaced_with = { { path = { "redis", "port" } } },
                message = "waiting-room: config.redis_port is deprecated, please use config.redis.port instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { port = value } }
              end,
            }},
          { redis_username = {
              type = "string",
              deprecation = {
                replaced_with = { { path = { "redis", "username" } } },
                message = "waiting-room: config.redis_username is deprecated, please use config.redis.username instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { username = value } }
              end,
            }},
          { redis_password = {
              type = "string",
              len_min = 0,
              deprecation = {
                replaced_with = { { path = { "redis", "password" } } },
                message = "waiting-room: config.redis_password is deprecated, please use config.redis.password instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { password = value } }
              end,
            }},
          { redis_database = {
              type = "integer",
              deprecation = {
                replaced_with = { { path = { "redis", "database" } } },
                message = "waiting-room: config.redis_database is deprecated, please use config.redis.database instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { database = value } }
              end,
            }},
          { redis_timeout = {
              type = "integer",
              deprecation = {
                replaced_with = { { path = { "redis", "timeout" } } },
                message = "waiting-room: config.redis_timeout is deprecated, please use config.redis.timeout instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { timeout = value } }
              end,
            }},
          { redis_pool_size = {
              type = "integer",
              deprecation = {
                replaced_with = { { path = { "redis", "keepalive_pool_size" } } },
                message = "waiting-room: config.redis_pool_size is deprecated, please use config.redis.keepalive_pool_size instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { keepalive_pool_size = value } }
              end,
            }},
          { redis_pool_backlog = {
              type = "integer",
              deprecation = {
                replaced_with = { { path = { "redis", "keepalive_backlog" } } },
                message = "waiting-room: config.redis_pool_backlog is deprecated, please use config.redis.keepalive_backlog instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { keepalive_backlog = value } }
              end,
            }},
          { redis_keepalive_timeout = {
              type = "integer",
              deprecation = {
                replaced_with = { { path = { "redis", "keepalive_timeout" } } },
                message = "waiting-room: config.redis_keepalive_timeout is deprecated, please use config.redis.keepalive_timeout instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { keepalive_timeout = value } }
              end,
            }},
          { redis_ssl = {
              type = "boolean",
              deprecation = {
                replaced_with = { { path = { "redis", "ssl" } } },
                message = "waiting-room: config.redis_ssl is deprecated, please use config.redis.ssl instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { ssl = value } }
              end,
            }},
          { redis_ssl_verify = {
              type = "boolean",
              deprecation = {
                replaced_with = { { path = { "redis", "ssl_verify" } } },
                message = "waiting-room: config.redis_ssl_verify is deprecated, please use config.redis.ssl_verify instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { ssl_verify = value } }
              end,
            }},
          { redis_server_name = {
              type = "string",
              deprecation = {
                replaced_with = { { path = { "redis", "server_name" } } },
                message = "waiting-room: config.redis_server_name is deprecated, please use config.redis.server_name instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { server_name = value } }
              end,
            }},
          { redis_cluster_seeds = {
              type = "array",
              -- Kong validates a shorthand array against this element schema
              -- (without `elements` it crashes at load) and, through
              -- replaced_with, back-fills it from redis.cluster_nodes, whose
              -- elements are {ip, port}: accept both host (old) and ip.
              elements = {
                type = "record",
                fields = {
                  { host = { type = "string", len_min = 1 } },
                  { ip = { type = "string", len_min = 1 } },
                  { port = { type = "integer", required = true, default = 6379,
                      between = { 1, 65535 } } },
                },
                entity_checks = {
                  -- exactly one: a stale host next to a new ip is an error
                  { only_one_of = { "host", "ip" } },
                },
              },
              deprecation = {
                replaced_with = { { path = { "redis", "cluster_nodes" } } },
                message = "waiting-room: config.redis_cluster_seeds is deprecated, please use config.redis.cluster_nodes instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                local nodes = {}
                if type(value) == "table" then
                  for index, seed in ipairs(value) do
                    if type(seed) == "table" then
                      local ip = seed.host
                      if ip == nil or ip == ngx.null then ip = seed.ip end
                      nodes[index] = { ip = ip, port = seed.port }
                    end
                  end
                end
                return { redis = { cluster_nodes = nodes } }
              end,
            }},
          { redis_cluster_max_redirects = {
              type = "integer",
              deprecation = {
                replaced_with = { { path = { "redis", "cluster_max_redirections" } } },
                message = "waiting-room: config.redis_cluster_max_redirects is deprecated, please use config.redis.cluster_max_redirections instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { cluster_max_redirections = value } }
              end,
            }},
          { redis_cluster_topology_ttl = {
              type = "number",
              deprecation = {
                replaced_with = { { path = { "redis", "cluster_topology_ttl" } } },
                message = "waiting-room: config.redis_cluster_topology_ttl is deprecated, please use config.redis.cluster_topology_ttl instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { cluster_topology_ttl = value } }
              end,
            }},
          { redis_circuit_breaker_enabled = {
              type = "boolean",
              deprecation = {
                replaced_with = { { path = { "redis", "circuit_breaker_enabled" } } },
                message = "waiting-room: config.redis_circuit_breaker_enabled is deprecated, please use config.redis.circuit_breaker_enabled instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { circuit_breaker_enabled = value } }
              end,
            }},
          { redis_circuit_breaker_error_threshold = {
              type = "integer",
              deprecation = {
                replaced_with = { { path = { "redis", "circuit_breaker_error_threshold" } } },
                message = "waiting-room: config.redis_circuit_breaker_error_threshold is deprecated, please use config.redis.circuit_breaker_error_threshold instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { circuit_breaker_error_threshold = value } }
              end,
            }},
          { redis_circuit_breaker_window = {
              type = "number",
              deprecation = {
                replaced_with = { { path = { "redis", "circuit_breaker_window" } } },
                message = "waiting-room: config.redis_circuit_breaker_window is deprecated, please use config.redis.circuit_breaker_window instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { circuit_breaker_window = value } }
              end,
            }},
          { redis_circuit_breaker_open_ttl = {
              type = "number",
              deprecation = {
                replaced_with = { { path = { "redis", "circuit_breaker_open_ttl" } } },
                message = "waiting-room: config.redis_circuit_breaker_open_ttl is deprecated, please use config.redis.circuit_breaker_open_ttl instead",
                removal_in_version = "2.0",
              },
              func = function(value)
                return { redis = { circuit_breaker_open_ttl = value } }
              end,
            }},
        },
      }},
  },
}

local config_fields = schema.fields[3].config.fields
for _, removed in ipairs(REMOVED_FIELDS) do
  local name, definition = removed[1], removed[2]
  definition.deprecation = {
    message = name .. " was removed in 3.2 and is ignored; delete it from the plugin configuration (the field is dropped in 2.0)",
    removal_in_version = "2.0",
    old_default = definition.default,
  }
  config_fields[#config_fields + 1] = { [name] = definition }
end

return schema
