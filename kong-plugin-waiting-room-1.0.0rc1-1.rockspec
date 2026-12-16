-- Version mapping: the plugin version (handler.lua VERSION, git tag) is
-- "1.0.0-rc.1" (SemVer). LuaRocks cannot parse that as a rockspec version
-- (the "-rc.1" part would be read as a non-numeric revision), so the rockspec
-- uses "1.0.0rc1-1": version 1.0.0rc1 (LuaRocks pre-release "rc" suffix), rockspec revision 1.
local plugin_name = "waiting-room"
local package_name = "kong-plugin-" .. plugin_name
local package_version = "1.0.0rc1"
local rockspec_revision = "1"

package = package_name
version = package_version .. "-" .. rockspec_revision

source = {
  url = "git+https://github.com/xuantu55/kong-plugin-waiting-room.git",
  tag = "v1.0.0-rc.1",
}

description = {
  summary = "Kong waiting room: queue and admit clients when an upstream is at capacity.",
  homepage = "https://github.com/xuantu55/kong-plugin-waiting-room",
  license = "Apache-2.0",
}

dependencies = {
  "lua ~> 5.1",
}

build = {
  type = "builtin",
  modules = {
    ["kong.plugins.waiting-room.background_coordinator"] = "kong/plugins/waiting-room/background_coordinator.lua",
    ["kong.plugins.waiting-room.handler"] = "kong/plugins/waiting-room/handler.lua",
    ["kong.plugins.waiting-room.helpers"] = "kong/plugins/waiting-room/helpers.lua",
    ["kong.plugins.waiting-room.lease_renewal"] = "kong/plugins/waiting-room/lease_renewal.lua",
    ["kong.plugins.waiting-room.metrics"] = "kong/plugins/waiting-room/metrics.lua",
    ["kong.plugins.waiting-room.queue_token"] = "kong/plugins/waiting-room/queue_token.lua",
    ["kong.plugins.waiting-room.redis_access"] = "kong/plugins/waiting-room/redis_access.lua",
    ["kong.plugins.waiting-room.redis_circuit"] = "kong/plugins/waiting-room/redis_circuit.lua",
    ["kong.plugins.waiting-room.redis_identity"] = "kong/plugins/waiting-room/redis_identity.lua",
    ["kong.plugins.waiting-room.redis_transport"] = "kong/plugins/waiting-room/redis_transport.lua",
    ["kong.plugins.waiting-room.redis_v7_keys"] = "kong/plugins/waiting-room/redis_v7_keys.lua",
    ["kong.plugins.waiting-room.release_queue"] = "kong/plugins/waiting-room/release_queue.lua",
    ["kong.plugins.waiting-room.response"] = "kong/plugins/waiting-room/response.lua",
    ["kong.plugins.waiting-room.schema"] = "kong/plugins/waiting-room/schema.lua",
    ["kong.plugins.waiting-room.slot_registry"] = "kong/plugins/waiting-room/slot_registry.lua",
    ["kong.plugins.waiting-room.storage_redis_scripts_v7"] = "kong/plugins/waiting-room/storage_redis_scripts_v7.lua",
    ["kong.plugins.waiting-room.storage_redis_v7"] = "kong/plugins/waiting-room/storage_redis_v7.lua",
    ["kong.plugins.waiting-room.vendor.resty.rediscluster"] = "kong/plugins/waiting-room/vendor/resty/rediscluster.lua",
    ["kong.plugins.waiting-room.vendor.resty.xmodem"] = "kong/plugins/waiting-room/vendor/resty/xmodem.lua",
  },
  install = {
    conf = {
      ["NOTICE"] = "NOTICE",
      ["vendor/LICENSE"] = "kong/plugins/waiting-room/vendor/LICENSE",
    },
  },
}
