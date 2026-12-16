// Pure response classifier for the multi-queue failover k6 workload.
//
// This module deliberately has no k6 imports so the fail-closed response
// contract can be exercised with Node without running any load.

const SAFE_UNAVAILABLE_REASONS = new Set([
  'background_coordinator_unavailable',
  'waiting_room_unavailable',
  'claim_pending',
]);
const MAX_RESPONSE_BODY_BYTES = 64 * 1024;
const MAX_POLL_HINT_SECONDS = 3600;
// claim_pending carries the remaining lease time (lease_ttl may be up to 86400).
const MAX_CLAIM_HINT_SECONDS = 86400;
const HINT_TOLERANCE = 0.001;
const RESPONSE_SCHEMA = 'waiting-room.v1';
const WAITING_ROOM_HEADER = 'true';
const SAFE_503_BODY_FIELDS = Object.freeze([
  'message',
  'poll',
  'reason',
  'schema_version',
  'status',
]);
const SAFE_503_POLL_FIELDS = Object.freeze(['after_seconds', 'source']);
const EXPIRED_410_BODY_FIELDS = Object.freeze([
  'action',
  'message',
  'reason',
  'schema_version',
  'status',
]);
const EXPIRED_410_MESSAGE =
  'Queue token no longer valid. Please resubmit your request.';
const ADMISSION_BODY_FIELDS = Object.freeze([
  'message',
  'path',
  'sleep_time',
  'success',
]);

function hasOwn(value, key) {
  return value !== null && typeof value === 'object'
    && Object.prototype.hasOwnProperty.call(value, key);
}

function isObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function hasExactFields(value, fields) {
  if (!isObject(value)) return false;
  const actual = Object.keys(value).sort();
  return actual.length === fields.length
    && actual.every((name, index) => name === fields[index]);
}

export function responseHeaderValue(headers, name) {
  if (!isObject(headers)) return undefined;
  const lower = name.toLowerCase();
  const key = Object.keys(headers).find(
    (candidate) => candidate.toLowerCase() === lower,
  );
  return key === undefined ? undefined : headers[key];
}

function contentTypeIsJson(headers) {
  const value = responseHeaderValue(headers, 'Content-Type');
  return typeof value === 'string'
    && value.split(';', 1)[0].trim().toLowerCase() === 'application/json';
}

function parseObjectBody(bodyText) {
  if (typeof bodyText !== 'string'
      || bodyText.length === 0
      || bodyText.length > MAX_RESPONSE_BODY_BYTES) {
    return null;
  }
  try {
    const value = JSON.parse(bodyText);
    return isObject(value) ? value : null;
  } catch (_) {
    return null;
  }
}

function finiteNonNegativeNumber(value) {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0
    ? value : undefined;
}

function matchingNumber(value, expected) {
  if (value === undefined || value === null || value === '') return false;
  const numeric = Number(value);
  return Number.isFinite(numeric)
    && Math.abs(numeric - expected) <= HINT_TOLERANCE;
}

function boundedPositiveNumber(value, max = MAX_POLL_HINT_SECONDS) {
  if (value === undefined || value === null || value === '') return undefined;
  const numeric = Number(value);
  if (!Number.isFinite(numeric) || numeric <= 0 || numeric > max) {
    return undefined;
  }
  return numeric;
}

function allowedReason(value) {
  return typeof value === 'string' && SAFE_UNAVAILABLE_REASONS.has(value)
    ? value : null;
}

function responseTokenPresent(body, headers) {
  const queue = isObject(body) && isObject(body.queue) ? body.queue : null;
  const headerToken = responseHeaderValue(headers, 'X-Queue-Token');
  return hasOwn(body, 'queue_token')
    || (queue !== null && hasOwn(queue, 'token'))
    || headerToken !== undefined;
}

function replayMaterialPresent(body, headers) {
  return responseTokenPresent(body, headers)
    || hasOwn(body, 'queue')
    || hasOwn(body, 'queue_position')
    || hasOwn(body, 'eta')
    || responseHeaderValue(headers, 'X-Queue-Position') !== undefined
    || responseHeaderValue(headers, 'X-Estimated-Wait') !== undefined;
}

function result({
  retryable = false,
  error,
  reason = null,
  pollAfterSeconds = null,
  replayLike = false,
  tokenPresent = false,
  contract = null,
}) {
  return Object.freeze({
    retryable,
    error,
    reason,
    poll_after_seconds: pollAfterSeconds,
    replay_like: replayLike,
    response_token_present: tokenPresent,
    contract,
  });
}

// A 503 is retryable only when it is the exact public fail-closed contract.
// In particular, a generic proxy/Kong 503, malformed JSON, a stale queued
// response, or a token-bearing response must never enter the retry loop.
export function classifyFailClosed503(status, headers, bodyText) {
  if (Number(status) !== 503) {
    return result({ error: 'status_not_503' });
  }
  const body = parseObjectBody(bodyText);
  if (body === null) return result({ error: 'invalid_json_body' });

  const headerReason = allowedReason(
    responseHeaderValue(headers, 'X-Waiting-Room-Reason'),
  );
  const bodyReason = allowedReason(body.reason);
  const reason = headerReason || bodyReason;
  const tokenPresent = responseTokenPresent(body, headers);
  const replayLike = replayMaterialPresent(body, headers);
  if (replayLike) {
    return result({
      error: 'replay_like_response',
      reason,
      replayLike: true,
      tokenPresent,
    });
  }

  if (!contentTypeIsJson(headers)) {
    return result({ error: 'invalid_content_type', reason });
  }
  if (responseHeaderValue(headers, 'X-Waiting-Room') !== WAITING_ROOM_HEADER
      || responseHeaderValue(headers, 'X-Waiting-Room-Schema') !== RESPONSE_SCHEMA
      || body.schema_version !== RESPONSE_SCHEMA
      || !hasExactFields(body, SAFE_503_BODY_FIELDS)
      || typeof body.message !== 'string'
      || body.message.length === 0
      || body.message.length > 4096) {
    return result({ error: 'invalid_unavailable_schema', reason });
  }
  if (responseHeaderValue(headers, 'X-Waiting-Room-Status') !== 'unavailable'
      || body.status !== 'unavailable') {
    return result({ error: 'invalid_unavailable_status', reason });
  }
  if (headerReason === null || bodyReason === null || headerReason !== bodyReason) {
    return result({ error: 'invalid_unavailable_reason', reason });
  }
  if (!hasExactFields(body.poll, SAFE_503_POLL_FIELDS)
      || body.poll.source !== (reason === 'claim_pending' ? 'claim_lease' : 'fallback')
      || typeof body.poll.after_seconds !== 'number') {
    return result({ error: 'invalid_poll_hint', reason });
  }

  const hintMax = reason === 'claim_pending' ? MAX_CLAIM_HINT_SECONDS : MAX_POLL_HINT_SECONDS;
  const bodyHint = boundedPositiveNumber(body.poll.after_seconds, hintMax);
  const preciseHeaderHint = boundedPositiveNumber(
    responseHeaderValue(headers, 'X-Poll-After'), hintMax,
  );
  const retryHeaderHint = boundedPositiveNumber(
    responseHeaderValue(headers, 'Retry-After'), hintMax,
  );
  // The plugin rounds the remaining lease once and sends the same whole
  // number in all three places.
  if (reason === 'claim_pending' && bodyHint !== undefined
      && (!Number.isInteger(bodyHint) || bodyHint !== preciseHeaderHint
          || bodyHint !== retryHeaderHint)) {
    return result({ error: 'invalid_poll_hint', reason });
  }
  if (bodyHint === undefined
      || preciseHeaderHint === undefined
      || retryHeaderHint === undefined
      || Math.abs(bodyHint - preciseHeaderHint) > HINT_TOLERANCE
      || Math.abs(Math.ceil(bodyHint) - retryHeaderHint) > HINT_TOLERANCE) {
    return result({ error: 'invalid_poll_hint', reason });
  }

  return result({
    retryable: true,
    error: null,
    reason: headerReason,
    pollAfterSeconds: bodyHint,
    contract: Object.freeze({
      schema_version: RESPONSE_SCHEMA,
      waiting_room: WAITING_ROOM_HEADER,
      waiting_room_schema: RESPONSE_SCHEMA,
      status: 'unavailable',
      reason: headerReason,
      poll_source: body.poll.source,
      poll_after_seconds: bodyHint,
      retry_after_seconds: retryHeaderHint,
    }),
  });
}

function expiredResult({
  valid = false,
  error,
  reason = null,
  replayLike = false,
  tokenPresent = false,
  contract = null,
}) {
  return Object.freeze({
    valid,
    error,
    reason,
    replay_like: replayLike,
    response_token_present: tokenPresent,
    contract,
  });
}

// HTTP 410 is never a successful failover outcome, but retaining its exact
// public contract distinguishes a real expired/missing queue member from an
// arbitrary proxy response without persisting response bodies or token data.
export function classifyExpired410(status, headers, bodyText) {
  if (Number(status) !== 410) {
    return expiredResult({ error: 'status_not_410' });
  }
  const body = parseObjectBody(bodyText);
  if (body === null) {
    return expiredResult({ error: 'invalid_json_body' });
  }
  const tokenPresent = responseTokenPresent(body, headers);
  const replayLike = replayMaterialPresent(body, headers);
  if (replayLike) {
    return expiredResult({
      error: 'replay_like_response',
      replayLike: true,
      tokenPresent,
    });
  }
  if (!contentTypeIsJson(headers)) {
    return expiredResult({ error: 'invalid_content_type' });
  }
  if (!hasExactFields(body, EXPIRED_410_BODY_FIELDS)
      || body.schema_version !== RESPONSE_SCHEMA
      || responseHeaderValue(headers, 'X-Waiting-Room') !== WAITING_ROOM_HEADER
      || responseHeaderValue(headers, 'X-Waiting-Room-Schema') !== RESPONSE_SCHEMA) {
    return expiredResult({ error: 'invalid_expired_schema' });
  }
  if (body.status !== 'expired'
      || responseHeaderValue(headers, 'X-Waiting-Room-Status') !== 'expired') {
    return expiredResult({ error: 'invalid_expired_status' });
  }
  const headerReason = responseHeaderValue(
    headers,
    'X-Waiting-Room-Reason',
  );
  if (body.reason !== 'queue_token_expired'
      || headerReason !== body.reason) {
    return expiredResult({
      error: 'invalid_expired_reason',
      reason: typeof body.reason === 'string' ? body.reason : null,
    });
  }
  if (body.action !== 'resubmit' || body.message !== EXPIRED_410_MESSAGE) {
    return expiredResult({
      error: 'invalid_expired_action',
      reason: body.reason,
    });
  }
  return expiredResult({
    valid: true,
    error: null,
    reason: body.reason,
    contract: Object.freeze({
      contract: 'waiting-room.expired-resubmit.v1',
      schema_version: RESPONSE_SCHEMA,
      status: 'expired',
      reason: body.reason,
      action: 'resubmit',
      response_token_present: false,
    }),
  });
}

function admissionResult({ admitted = false, error, contract = null }) {
  return Object.freeze({ admitted, error, contract });
}

// HTTP 200 is an admission only when it is demonstrably the response emitted
// by the pinned benchmark upstream. This prevents a proxy/default echo 200 from
// being counted as a successful waiting-room flow.
export function classifyAdmission200(status, headers, bodyText, expectedPath) {
  if (Number(status) !== 200) {
    return admissionResult({ error: 'status_not_200' });
  }
  if (!contentTypeIsJson(headers)) {
    return admissionResult({ error: 'invalid_content_type' });
  }
  for (const name of [
    'X-Waiting-Room',
    'X-Waiting-Room-Schema',
    'X-Waiting-Room-Status',
    'X-Waiting-Room-Reason',
    'X-Queue-Token',
    'X-Queue-Position',
    'X-Estimated-Wait',
  ]) {
    if (responseHeaderValue(headers, name) !== undefined) {
      return admissionResult({ error: 'waiting_room_response_not_upstream' });
    }
  }
  const body = parseObjectBody(bodyText);
  if (body === null || !hasExactFields(body, ADMISSION_BODY_FIELDS)) {
    return admissionResult({ error: 'invalid_upstream_body' });
  }
  const sleepSeconds = finiteNonNegativeNumber(body.sleep_time);
  if (body.success !== true
      || typeof expectedPath !== 'string'
      || body.path !== expectedPath
      || sleepSeconds === undefined
      || sleepSeconds > 3600
      || body.message !== `Request processed after ${sleepSeconds.toFixed(4)}s sleep`) {
    return admissionResult({ error: 'invalid_upstream_contract' });
  }
  return admissionResult({
    admitted: true,
    error: null,
    contract: Object.freeze({
      contract: 'rig-sleep3.v1',
      path: body.path,
      sleep_seconds: sleepSeconds,
      success: true,
    }),
  });
}

function queueResult({
  valid = false,
  error,
  body = null,
  token = null,
  position = null,
  etaKnown = null,
  etaMode = null,
  etaSeconds = null,
  displaySeconds = null,
  queueSeconds = null,
  processingHintSeconds = null,
  pollAfterSeconds = null,
  reason = null,
}) {
  return Object.freeze({
    valid,
    error,
    body,
    token,
    position,
    eta_known: etaKnown,
    eta_mode: etaMode,
    eta_seconds: etaSeconds,
    display_seconds: displaySeconds,
    queue_seconds: queueSeconds,
    processing_hint_seconds: processingHintSeconds,
    poll_after_seconds: pollAfterSeconds,
    reason,
  });
}

// Validate the complete public queued response, including all redundant
// body/header ETA projections. Returning the parsed token is intentional: the
// caller needs it for the next request, but must fingerprint rather than log it.
export function classifyQueued429(status, headers, bodyText) {
  if (Number(status) !== 429) {
    return queueResult({ error: 'status_not_429' });
  }
  if (!contentTypeIsJson(headers)) {
    return queueResult({ error: 'invalid_content_type' });
  }
  const body = parseObjectBody(bodyText);
  if (body === null) return queueResult({ error: 'invalid_json_body' });
  if (body.schema_version !== RESPONSE_SCHEMA
      || responseHeaderValue(headers, 'X-Waiting-Room') !== WAITING_ROOM_HEADER
      || responseHeaderValue(headers, 'X-Waiting-Room-Schema') !== RESPONSE_SCHEMA
      || body.status !== 'queued'
      || responseHeaderValue(headers, 'X-Waiting-Room-Status') !== 'queued') {
    return queueResult({ error: 'invalid_queue_schema', body });
  }
  const reason = allowedReason(body.reason) === null
    && ['waiting_room_queued', 'already_queued'].includes(body.reason)
    ? body.reason : null;
  if (reason === null
      || responseHeaderValue(headers, 'X-Waiting-Room-Reason') !== reason) {
    return queueResult({ error: 'invalid_queue_reason', body });
  }

  const queue = isObject(body.queue) ? body.queue : null;
  const position = queue ? finiteNonNegativeNumber(queue.position) : undefined;
  if (!Number.isInteger(position) || position < 1
      || body.queue_position !== position
      || !matchingNumber(responseHeaderValue(headers, 'X-Queue-Position'), position)) {
    return queueResult({ error: 'invalid_queue_position', body, reason });
  }
  const tokenValues = [
    queue && queue.token,
    body.queue_token,
    responseHeaderValue(headers, 'X-Queue-Token'),
  ];
  if (tokenValues.some((value) => typeof value !== 'string'
        || value.length === 0 || value.length > 8192 || /[\r\n\0]/.test(value))
      || tokenValues.some((value) => value !== tokenValues[0])) {
    return queueResult({
      error: 'invalid_queue_token', body, position, reason,
    });
  }

  const poll = isObject(body.poll) ? body.poll : null;
  const pollAfter = poll && boundedPositiveNumber(poll.after_seconds);
  const precisePoll = boundedPositiveNumber(
    responseHeaderValue(headers, 'X-Poll-After'),
  );
  const retryAfter = boundedPositiveNumber(
    responseHeaderValue(headers, 'Retry-After'),
  );
  if (pollAfter === undefined
      || typeof poll.source !== 'string'
      || !/^[a-z][a-z0-9_-]{0,63}$/.test(poll.source)
      || precisePoll === undefined
      || retryAfter === undefined
      || Math.abs(pollAfter - precisePoll) > HINT_TOLERANCE
      || Math.abs(Math.ceil(pollAfter) - retryAfter) > HINT_TOLERANCE) {
    return queueResult({
      error: 'invalid_poll_hint',
      body,
      token: tokenValues[0],
      position,
      reason,
    });
  }

  const eta = isObject(body.eta) ? body.eta : null;
  if (eta === null || typeof eta.known !== 'boolean') {
    return queueResult({
      error: 'invalid_eta_shape',
      body,
      token: tokenValues[0],
      position,
      pollAfterSeconds: pollAfter,
      reason,
    });
  }
  const headerMode = responseHeaderValue(headers, 'X-Waiting-Room-ETA-Mode');
  if (eta.known === false) {
    const numericFieldsAbsent = [
      'seconds',
      'display_seconds',
      'queue_seconds',
      'processing_hint_seconds',
    ].every((name) => !hasOwn(eta, name))
      && !hasOwn(body, 'estimated_wait_seconds')
      && responseHeaderValue(headers, 'X-Estimated-Wait') === undefined;
    const safeBodyMode = eta.mode === undefined
      || eta.mode === 'unknown'
      || eta.mode === 'disabled';
    const exactEtaFields = Object.keys(eta).every(
      (name) => name === 'known' || name === 'mode',
    );
    if (!numericFieldsAbsent
        || headerMode !== undefined
        || !safeBodyMode
        || !exactEtaFields) {
      return queueResult({
        error: 'invalid_eta_unknown_contract',
        body,
        token: tokenValues[0],
        position,
        pollAfterSeconds: pollAfter,
        reason,
      });
    }
    return queueResult({
      valid: true,
      error: null,
      body,
      token: tokenValues[0],
      position,
      etaKnown: false,
      etaMode: eta.mode || null,
      pollAfterSeconds: pollAfter,
      reason,
    });
  }

  const publicEta = finiteNonNegativeNumber(eta.seconds);
  const display = finiteNonNegativeNumber(eta.display_seconds);
  const queueSeconds = finiteNonNegativeNumber(eta.queue_seconds);
  const processingPresent = hasOwn(eta, 'processing_hint_seconds');
  const processing = processingPresent
    ? finiteNonNegativeNumber(eta.processing_hint_seconds)
    : 0;
  if (publicEta === undefined
      || display === undefined
      || queueSeconds === undefined
      || processing === undefined
      || typeof eta.mode !== 'string'
      || eta.mode.length === 0
      || eta.mode !== headerMode
      || !matchingNumber(body.estimated_wait_seconds, display)
      || !matchingNumber(
        responseHeaderValue(headers, 'X-Estimated-Wait'),
        publicEta,
      )
      || Math.abs(queueSeconds + processing - display) > HINT_TOLERANCE) {
    return queueResult({
      error: 'contradictory_eta_contract',
      body,
      token: tokenValues[0],
      position,
      pollAfterSeconds: pollAfter,
      reason,
    });
  }
  return queueResult({
    valid: true,
    error: null,
    body,
    token: tokenValues[0],
    position,
    etaKnown: true,
    etaMode: eta.mode,
    etaSeconds: publicEta,
    displaySeconds: display,
    queueSeconds,
    processingHintSeconds: processingPresent ? processing : null,
    pollAfterSeconds: pollAfter,
    reason,
  });
}

// Keep the latest numeric ETA/display through an unknown sample. This makes
// 5 -> unknown -> 999 a visible unexplained rise instead of resetting history.
export function advanceLastKnownEtaDisplay(previous, observation) {
  const prior = isObject(previous) ? previous : {};
  const current = isObject(observation) ? observation : {};
  const eta = Number.isFinite(current.eta) ? current.eta : prior.eta;
  const display = Number.isFinite(current.display)
    ? current.display : prior.display;
  return Object.freeze({
    eta: Number.isFinite(eta) ? eta : null,
    display: Number.isFinite(display) ? display : null,
  });
}

export function classifyLastKnownEtaDisplayRise(previous, observation) {
  const prior = advanceLastKnownEtaDisplay({}, previous);
  const current = isObject(observation) ? observation : {};
  const displayRose = Number.isFinite(prior.display)
    && Number.isFinite(current.display)
    && current.display - prior.display > 0.1;
  const etaRose = Number.isFinite(prior.eta)
    && Number.isFinite(current.eta)
    && current.eta - prior.eta > 0.1;
  const expectedDisplay = Number.isFinite(prior.display)
    && Number.isFinite(current.eta)
    ? Math.max(prior.display, Math.ceil(current.eta)) : null;
  const etaExplained = displayRose && etaRose
    && expectedDisplay !== null
    && Math.abs(current.display - expectedDisplay) <= HINT_TOLERANCE;
  return Object.freeze({
    display_rose: displayRose,
    eta_rose: etaRose,
    eta_explained: etaExplained,
    unexplained_display_rise: displayRose && !etaExplained,
  });
}

// Small dependency-free smoke matrix used by the focused Node test. It makes
// accidental broadening of retryable 503s visible without running any load.
export function selfTestFailClosed503Classifier() {
  const headers = {
    'Content-Type': 'application/json',
    'Retry-After': '2',
    'X-Poll-After': '1.25',
    'X-Waiting-Room': 'true',
    'X-Waiting-Room-Reason': 'waiting_room_unavailable',
    'X-Waiting-Room-Schema': 'waiting-room.v1',
    'X-Waiting-Room-Status': 'unavailable',
  };
  const body = JSON.stringify({
    schema_version: 'waiting-room.v1',
    status: 'unavailable',
    reason: 'waiting_room_unavailable',
    message: 'retry later',
    poll: { after_seconds: 1.25, source: 'fallback' },
  });
  const valid = classifyFailClosed503(503, headers, body);
  const generic = classifyFailClosed503(503, {
    'Content-Type': 'text/html',
  }, '<html>upstream unavailable</html>');
  const tokenBearing = classifyFailClosed503(503, {
    ...headers,
    'X-Queue-Token': 'self-test-only',
  }, body);
  const claimHeaders = (hint) => ({
    ...headers, 'X-Waiting-Room-Reason': 'claim_pending',
    'Retry-After': String(hint), 'X-Poll-After': String(hint),
  });
  const claimBody = (source, hint) => JSON.stringify({
    schema_version: 'waiting-room.v1',
    status: 'unavailable',
    reason: 'claim_pending',
    message: 'retry later',
    poll: { after_seconds: hint, source },
  });
  const claimPending = classifyFailClosed503(503, claimHeaders(7), claimBody('claim_lease', 7));
  const claimLong = classifyFailClosed503(503, claimHeaders(7199), claimBody('claim_lease', 7199));
  const claimFraction = classifyFailClosed503(503, {
    ...claimHeaders(2), 'X-Poll-After': '1.25',
  }, claimBody('claim_lease', 1.25));
  const claimWrongSource = classifyFailClosed503(503, claimHeaders(7), claimBody('fallback', 7));
  if (!valid.retryable || valid.reason !== 'waiting_room_unavailable'
      || !claimPending.retryable || claimPending.reason !== 'claim_pending'
      || !claimLong.retryable || claimFraction.retryable
      || claimWrongSource.retryable
      || generic.retryable || tokenBearing.retryable || !tokenBearing.replay_like) {
    throw new Error('multi-queue-failover: fail-closed classifier self-test failed');
  }
  return Object.freeze({
    valid_retryable: valid.retryable,
    generic_retryable: generic.retryable,
    token_bearing_replay_like: tokenBearing.replay_like,
  });
}
