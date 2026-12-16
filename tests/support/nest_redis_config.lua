-- Test-only: build config.redis for contract tests (production uses Kong shorthands).

local DEFAULT_PORT = 6379

local FLAT_TO_NESTED = {
  redis_mode = "mode",
  redis_host = "host",
  redis_port = "port",
  redis_username = "username",
  redis_password = "password",
  redis_database = "database",
  redis_timeout = "timeout",
  redis_pool_size = "keepalive_pool_size",
  redis_pool_backlog = "keepalive_backlog",
  redis_keepalive_timeout = "keepalive_timeout",
  redis_ssl = "ssl",
  redis_ssl_verify = "ssl_verify",
  redis_server_name = "server_name",
  redis_cluster_max_redirects = "cluster_max_redirections",
  redis_cluster_topology_ttl = "cluster_topology_ttl",
  redis_circuit_breaker_enabled = "circuit_breaker_enabled",
  redis_circuit_breaker_error_threshold = "circuit_breaker_error_threshold",
  redis_circuit_breaker_window = "circuit_breaker_window",
  redis_circuit_breaker_open_ttl = "circuit_breaker_open_ttl",
}

return function(conf)
  if type(conf) ~= "table" then
    return conf
  end
  if type(conf.redis) == "table" then
    return conf
  end
  local redis = {}
  for flat, nested in pairs(FLAT_TO_NESTED) do
    if conf[flat] ~= nil then
      redis[nested] = conf[flat]
    end
  end
  local seeds = conf.redis_cluster_seeds
  if type(seeds) == "table" then
    local nodes = {}
    for index, seed in ipairs(seeds) do
      if type(seed) == "table" then
        nodes[index] = {
          ip = seed.host or seed.ip,
          port = seed.port or DEFAULT_PORT,
        }
      end
    end
    redis.cluster_nodes = nodes
  end
  conf.redis = redis
  return conf
end