// Pure configuration and selection helpers for the rig's k6 workload
// used by multi-queue-failover.js.
//
// This module deliberately has no k6 imports so its distribution contract can
// be tested with a regular JavaScript runtime as well as loaded by k6.

// Kong route/service ownership is encoded as "<route-uuid>:<service-uuid>".
// The colon is therefore part of the public owner identity, not a separator
// supplied by the load generator.
const OWNER_PATTERN = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;

function fail(message) {
  throw new Error(`multi-queue: ${message}`);
}

export function parseTargets(raw, maxTargets = 10000) {
  if (!Number.isInteger(maxTargets) || maxTargets < 1 || maxTargets > 10000) {
    fail('MAX_TARGETS must be an integer between 1 and 10000');
  }
  if (typeof raw !== 'string' || raw.trim() === '') {
    fail('TARGETS_JSON is required');
  }

  let decoded;
  try {
    decoded = JSON.parse(raw);
  } catch (_) {
    fail('TARGETS_JSON must be valid JSON');
  }
  if (!Array.isArray(decoded) || decoded.length < 1) {
    fail('TARGETS_JSON must be a non-empty array');
  }
  if (decoded.length > maxTargets) {
    fail(`TARGETS_JSON exceeds MAX_TARGETS=${maxTargets}`);
  }

  const owners = new Set();
  const endpoints = new Set();
  return decoded.map((entry, index) => {
    if (!entry || typeof entry !== 'object' || Array.isArray(entry)) {
      fail(`target ${index} must be an object`);
    }
    const keys = Object.keys(entry).sort();
    const hasExactKeys = (expectedKeys) => (
      keys.length === expectedKeys.length
      && keys.every((key, keyIndex) => key === expectedKeys[keyIndex])
    );
    if (!hasExactKeys(['owner', 'path']) && !hasExactKeys(['host', 'owner', 'path'])) {
      fail(`target ${index} must have exactly owner, path and optional host`);
    }

    const owner = entry.owner;
    const path = entry.path;
    const host = entry.host === undefined ? '' : entry.host;
    if (typeof owner !== 'string' || !OWNER_PATTERN.test(owner)) {
      fail(`target ${index} owner must match ${OWNER_PATTERN}`);
    }
    if (owners.has(owner)) fail(`duplicate owner: ${owner}`);
    owners.add(owner);

    if (typeof path !== 'string' || !path.startsWith('/') || path.startsWith('//')
      || path.includes('#') || /[\u0000-\u001f\u007f]/.test(path)) {
      fail(`target ${index} path must be an absolute-path reference without a fragment`);
    }
    if (typeof host !== 'string' || /[\u0000-\u0020\u007f/]/.test(host)) {
      fail(`target ${index} host is invalid`);
    }

    // An endpoint may map to only one declared owner. Otherwise the harness
    // would claim to exercise queue isolation that cannot exist at HTTP level.
    const endpoint = `${host}\u0000${path}`;
    if (endpoints.has(endpoint)) fail(`duplicate endpoint for owner: ${owner}`);
    endpoints.add(endpoint);
    return Object.freeze({ owner, path, host });
  });
}

export function buildDistribution(targets, name, zipfExponent, hotOwner) {
  if (!Array.isArray(targets) || targets.length < 1) {
    fail('at least one target is required');
  }
  if (!['uniform', 'zipf', 'one-hot'].includes(name)) {
    fail('DISTRIBUTION must be uniform, zipf, or one-hot');
  }

  if (name === 'one-hot') {
    if (typeof hotOwner !== 'string' || hotOwner === '') {
      fail('HOT_OWNER is required for one-hot distribution');
    }
    const selected = targets.findIndex((target) => target.owner === hotOwner);
    if (selected < 0) fail(`HOT_OWNER is not present in TARGETS_JSON: ${hotOwner}`);
    return Object.freeze({ name, cumulative: Object.freeze([]), selected });
  }

  let weights;
  if (name === 'uniform') {
    weights = targets.map(() => 1);
  } else {
    if (!Number.isFinite(zipfExponent) || zipfExponent <= 0 || zipfExponent > 10) {
      fail('ZIPF_EXPONENT must be greater than 0 and at most 10');
    }
    // TARGETS_JSON order is the explicit Zipf rank: first is hottest.
    weights = targets.map((_, index) => 1 / ((index + 1) ** zipfExponent));
  }

  const total = weights.reduce((sum, value) => sum + value, 0);
  let running = 0;
  const cumulative = weights.map((weight, index) => {
    running += weight / total;
    return index === weights.length - 1 ? 1 : running;
  });
  return Object.freeze({ name, cumulative: Object.freeze(cumulative), selected: -1 });
}

export function selectTargetIndex(distribution, randomUnit) {
  if (distribution.name === 'one-hot') return distribution.selected;
  if (!Number.isFinite(randomUnit) || randomUnit < 0 || randomUnit >= 1) {
    fail('selector input must be in [0, 1)');
  }

  let low = 0;
  let high = distribution.cumulative.length - 1;
  while (low < high) {
    const middle = low + Math.floor((high - low) / 2);
    if (randomUnit < distribution.cumulative[middle]) high = middle;
    else low = middle + 1;
  }
  return low;
}

// The failover workload begins its uniform schedule with one rotated,
// exact catalog cycle. This makes every queue observable before the short
// fault barrier without changing the long-run seeded uniform distribution.
export function selectCoveredTargetIndex(
  distribution,
  randomUnit,
  iteration,
  rotation,
) {
  if (!Number.isInteger(iteration) || iteration < 0) {
    fail('covered selector iteration must be a non-negative integer');
  }
  if (!Number.isInteger(rotation) || rotation < 0 || rotation > 0xffffffff) {
    fail('covered selector rotation must be an unsigned 32-bit integer');
  }
  const targetCount = distribution.cumulative.length;
  if (distribution.name === 'uniform' && iteration < targetCount) {
    return (rotation + iteration) % targetCount;
  }
  return selectTargetIndex(distribution, randomUnit);
}

// Display is monotonic for a live queued flow unless the Redis-backed public
// ETA itself rises. In that case the plugin corrects display on the same poll to the
// exact public floor; a delayed correction or overshoot is unexplained.
export function classifyDisplayEtaRise(
  previousDisplay,
  display,
  previousEta,
  eta,
  riseTolerance = 0.1,
  equalityTolerance = 0.001,
) {
  // Display continuity is an independent contract. A missing ETA sample must
  // never hide a real display rise; it merely makes that rise unexplainable.
  const displayRose = Number.isFinite(previousDisplay) && Number.isFinite(display)
    && display - previousDisplay > riseTolerance;
  const etaRose = Number.isFinite(previousEta) && Number.isFinite(eta)
    && eta - previousEta > riseTolerance;
  const expectedDisplay = Math.max(previousDisplay, Math.ceil(eta));
  const etaExplained = displayRose && etaRose
    && Math.abs(display - expectedDisplay) <= equalityTolerance;
  return Object.freeze({
    displayRose,
    etaRose,
    expectedDisplay: Number.isFinite(previousDisplay) && Number.isFinite(eta)
      ? expectedDisplay : null,
    etaExplained,
    unexplainedDisplayRise: displayRose && !etaExplained,
  });
}

// A stable 32-bit avalanche makes target choice reproducible for the same
// seed/VU/iteration while avoiding correlated sequential owner selection.
export function deterministicUnit(seed, vu, iteration) {
  if (!Number.isInteger(seed) || seed < 0 || seed > 0xffffffff) {
    fail('SELECTION_SEED must be an unsigned 32-bit integer');
  }
  if (!Number.isInteger(vu) || vu < 1 || !Number.isInteger(iteration) || iteration < 0) {
    fail('VU and iteration must be non-negative integers (VU starts at 1)');
  }
  let value = (seed ^ Math.imul(vu, 0x9e3779b1)
    ^ Math.imul(iteration + 1, 0x85ebca6b)) >>> 0;
  value ^= value >>> 16;
  value = Math.imul(value, 0x7feb352d) >>> 0;
  value ^= value >>> 15;
  value = Math.imul(value, 0x846ca68b) >>> 0;
  value ^= value >>> 16;
  return (value >>> 0) / 0x100000000;
}
