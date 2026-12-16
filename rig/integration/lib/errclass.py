"""The ONE mapping from what the storage returns to the error classes the
integration suite asserts on.

The storage (`storage_redis_v7.lua`) reports a failure to its callers as
`error` (a string) and, for admit/poll, `error_kind` (derived from the
transport outcome). Release, renew and state return only the string, so the
transport's own texts appear here. Both clients are listed: today's
`redis_cluster.lua` and the phase-2 adapter on `resty.rediscluster`
(transport design: `transport_unavailable`
becomes `rejected`; `topology_repair_pending`, `recovery_probe_pending`,
`contextual_anchor_ambiguous` disappear). The Lua driver receives this table
as JSON and applies the same algorithm (first match wins), so there is no
second copy.

Matching is deliberately narrow: exact strings, anchored prefixes, the
anchored `tried N times: ` form, and WR_V7_* codes. No substring match on
ordinary words: an unknown text is `other`, and `other` fails the case.

Classes:
  ok                 no error
  write_unavailable  exactly the storage's public `redis_write_unavailable`
  identity_conflict  queue metadata belongs to another layout, contract or
                     owner (a tunable change is not one)
  application        Redis executed and refused (script/application error)
  unavailable        transient transport/topology failure, not executed or
                     ambiguous (timeout, closed socket, connect/auth refused,
                     redirect/cluster-down, deadline)
  crash              the storage call raised a Lua error (never acceptable)
  other              anything this table does not know (gated)
"""
import json
import re

CLASSES = ("ok", "write_unavailable", "identity_conflict", "application",
           "unavailable", "crash", "other")

UNAVAILABLE_EXACT = (
    "timeout",
    "closed",
    "connection reset by peer",
    "connection reset",
    # today's client (redis_cluster.lua)
    "Redis Cluster operation deadline exceeded",
    # standalone transport: deadline passed before the script was sent
    "Redis operation deadline exceeded",
    "Redis Cluster topology forced refresh cooldown active",
    "Redis Cluster topology still advertises a failed primary",
    "Redis Cluster TRYAGAIN retry limit exhausted",
    "Redis Cluster TRYAGAIN backoff failed",
    "Redis Cluster redirect limit exhausted",
    "Redis Cluster authentication failed",
    "Redis Cluster authentication timed out",
    "Redis Cluster recovery topology preflight failed",
    "Redis Cluster topology refresh follower deadline exceeded",
    "Redis Cluster topology refresh generation changed",
)

UNAVAILABLE_PREFIXES = (
    # today's client
    "Redis Cluster topology unavailable: ",
    "Redis Cluster connect failed: ",
    "Redis Cluster ASKING failed: ",
    "Redis Cluster MOVED target could not be verified: ",
    "Redis Cluster topology has no primary for slot ",
    # phase-2 adapter: library texts with outcome `rejected` (LIBRARY_PREFIXES)
    "Cannot executing command, cluster status is failed!",
    "failed to execute command, reaches maximum redirection attempts",
    "nested asking redirection occurred",
    " cannot parse ask redirection",
    "failed to fetch slots",
    "not slots information present",
    "serv_list is empty",
    "failed to acquire the lock",
    "failed to create lock",
    " redis cluster config",
    # phase-2 adapter: connection-level refusals (CONNECTION_ERR_PREFIXES)
    "ERR invalid password",
    "ERR Client sent AUTH, but no password is set",
    "ERR AUTH <password> called without any password configured",
    "ERR max number of clients reached",
    # standalone transport (3.2): connect failed, nothing sent (`rejected`)
    "Redis connect failed: ",
    # Redis replies meaning "not executed"
    "READONLY ", "CLUSTERDOWN ", "LOADING ", "TRYAGAIN ", "MASTERDOWN ",
    "MOVED ", "ASK ", "WRONGPASS ", "NOAUTH ",
)

APPLICATION_PREFIXES = (
    "Cannot execute eval",  # phase-2 library: `definite`
)

# (field, match, value, class). field: "kind" = error_kind, "error" = string.
# match: exact | prefix | tried (anchored "tried N times: ") | wr_code
# (the WR_V7_ code `value` appears as a token) | wr_any (any WR_V7_ code).
RULES = (
    ("error", "exact", "redis_write_unavailable", "write_unavailable"),
    ("error", "wr_code", "WR_V7_IDENTITY_CONFLICT", "identity_conflict"),
    ("error", "wr_any", "", "application"),
    # error_kind = the storage's own declaration (old and new outcome names)
    ("kind", "exact", "route_application", "application"),
    ("kind", "exact", "definite", "application"),
    ("kind", "exact", "shard_unavailable", "unavailable"),
    ("kind", "exact", "topology_repair_pending", "unavailable"),
    ("kind", "exact", "recovery_probe_pending", "unavailable"),
    ("kind", "exact", "contextual_anchor_ambiguous", "unavailable"),
    ("kind", "exact", "transport_unavailable", "unavailable"),
    ("kind", "exact", "rejected", "unavailable"),
    ("kind", "exact", "ambiguous", "unavailable"),
) + tuple(("error", "exact", v, "unavailable") for v in UNAVAILABLE_EXACT) \
  + tuple(("error", "prefix", v, "unavailable") for v in UNAVAILABLE_PREFIXES) \
  + (("error", "tried", "", "unavailable"),) \
  + tuple(("error", "prefix", v, "application") for v in APPLICATION_PREFIXES)
# Note: a write-quorum kind (shard_write_unavailable / write_quorum_unavailable)
# is NOT a rule: the storage must then return exactly redis_write_unavailable;
# anything else is `other`.

_TRIED = re.compile(r"tried \d+ times: ")
_WR_ANY = re.compile(r"WR_V7_[A-Z_]+")


def _match(match, value, subject):
    if match == "exact":
        return subject == value
    if match == "prefix":
        return subject.startswith(value)
    if match == "tried":
        return _TRIED.match(subject) is not None
    if match == "wr_code":
        return value in _WR_ANY.findall(subject)
    if match == "wr_any":
        return _WR_ANY.search(subject) is not None
    raise ValueError("unknown match %r" % match)


def classify(error=None, kind=None, crashed=False):
    """Class of one storage call result (same algorithm as the Lua driver)."""
    if crashed:
        return "crash"
    if error is None and kind is None:
        return "ok"
    error = "" if error is None else str(error)
    kind = "" if kind is None else str(kind)
    for field, match, value, cls in RULES:
        subject = kind if field == "kind" else error
        if subject and _match(match, value, subject):
            return cls
    return "other"


def rules_json():
    return json.dumps([{"field": f, "match": m, "value": v, "class": c}
                       for f, m, v, c in RULES], separators=(",", ":"))
