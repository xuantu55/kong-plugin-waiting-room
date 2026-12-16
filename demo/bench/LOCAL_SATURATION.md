# Legacy local saturation benchmark

This runner is kept for reference only. It predates the 1.0 layout (it expects
the plugin Lua modules at the repository root, not under
`kong/plugins/waiting-room/`), is not maintained, and both orchestrators exit
`64` unless `ALLOW_HISTORICAL_LOCAL_K6=true` is set. For load and fault runs
use the rig described in [rig/README.md](../../rig/README.md).

What it does: it builds a Kong image from a plugin source snapshot, starts a
local Kong, Redis and a sleep backend (`demo/docker-compose.benchmark.yml`),
and drives the route with k6 at several arrival rates, restarting and warming
Kong between rates.

```bash
ALLOW_HISTORICAL_LOCAL_K6=true \
RUN_LABEL=baseline \
RATE_STEPS='90 100 110' \
DURATION=30s \
demo/bench/orchestrators/local-saturation-baseline.sh
```

Defaults: queue-token pacing disabled, `claim_window=0`, 1,500 pre-allocated
VUs, 2,000 maximum VUs. Override `QUEUE_TOKEN_PACING_ENABLED` or `CLAIM_WINDOW`
only for an explicitly labelled experiment.

Artifacts are written beneath `.benchmark-runs/` and include the Lua source
tree hash, rendered config hash, image metadata, raw k6 JSON, Redis counters,
backend stats, and container resource samples. A case with missing or invalid
evidence is `INVALID`; it is never converted to a zero-valued PASS.

The unprotected stack reference route can be measured separately:

```bash
URL_PATH=/control/ EXPECTED_BACKEND_LIMIT=0 \
RATE_STEPS='100 125 150 175 200' DURATION=30s \
RUN_LABEL=control-reference \
ALLOW_HISTORICAL_LOCAL_K6=true \
demo/bench/orchestrators/local-saturation-baseline.sh
```

Run the sampled-body log redaction test and fail-closed fault smoke with:

```bash
node demo/bench/k6/log-sanitizer.test.mjs
ALLOW_HISTORICAL_LOCAL_K6=true \
  demo/bench/orchestrators/local-fail-closed-smoke.sh
```
