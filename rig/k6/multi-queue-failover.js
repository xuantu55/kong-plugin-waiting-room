// Constant-arrival, many-owner failover workload for the waiting-room plugin.
//
// Attempt/flow frames are parsed by rig/lib/frames.py.
//
// One iteration is one user flow. The target and X-Client-ID are selected once
// and the latest queue token is carried until a terminal response. A 503 is
// retryable only when multi-queue-failover-lib.js classifies it as the exact
// public fail-closed response; transport errors and every other 5xx are hard
// correctness failures.
//
// Required env:
//   BASE_URL
//   TARGETS_JSON=[{"owner":"<route-uuid>:<service-uuid>","path":"/rig/q1"}, ...]
//     (at least 2)
//   RUN_ID
//   FAILOVER_MODE, FAILOVER_PROFILE
//   LOG_FLOW_SUMMARY=1
//
// Load env:
//   RATE, TIME_UNIT, DURATION, PRE_ALLOCATED_VUS, MAX_VUS, GRACEFUL_STOP,
//   FLOW_DEADLINE, REQUEST_TIMEOUT, MAX_POLLS, POLL_MIN, POLL_CAP,
//   CLAIM_WINDOW.
//
// Distribution env:
//   DISTRIBUTION=uniform|zipf|one-hot, ZIPF_EXPONENT, HOT_OWNER,
//   SELECTION_SEED.
//
// Output env:
//   LABEL, HOST_HEADER, SUMMARY_OUT, MANIFEST_OUT.

import http from 'k6/http';
import { sleep } from 'k6';
import exec from 'k6/execution';
import crypto from 'k6/crypto';
import encoding from 'k6/encoding';
import { Counter, Rate, Trend } from 'k6/metrics';
import {
  buildDistribution,
  classifyDisplayEtaRise,
  deterministicUnit,
  parseTargets,
  selectCoveredTargetIndex,
} from './multi-queue-lib.js';
import {
  classifyAdmission200,
  classifyExpired410,
  classifyFailClosed503,
  classifyQueued429,
  responseHeaderValue,
} from './multi-queue-failover-lib.js';

const OWNER_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}:[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/;
const FRAME_MARKER = 'MQ_FRAME_V1';
const FRAME_CHUNK_CHARS = 816;
const FRAME_MAX_PARTS = 128;
const FRAME_MAX_PAYLOAD_BYTES = 64 * 1024;
const FRAME_MAX_MESSAGE_CHARS = 912;
const ATTEMPT_FRAME_FIELDS = Object.freeze([
  'schema_version', 'harness', 'label', 'run_id', 'flow_id', 'owner',
  'path', 'started_at_unix_ms', 'terminal_at_unix_ms', 'attempt',
  'received_at_unix_ms', 'sent_at_unix_ms', 'status', 'classification',
  'reason', 'validation_error', 'request_token_fingerprint',
  'response_token_fingerprint', 'effective_token_fingerprint',
  'safe_503_contract', 'token_expiry_contract', 'admission_contract',
  'position', 'eta_known', 'eta_mode', 'eta_seconds', 'display_seconds',
  'queue_seconds', 'processing_hint_seconds', 'poll_after_seconds',
]);
const FLOW_FRAME_FIELDS = Object.freeze([
  'schema_version', 'harness', 'label', 'run_id', 'failover_mode',
  'failover_profile', 'flow_id', 'owner', 'path', 'distribution', 'outcome',
  'status', 'started_at_unix_ms', 'terminal_at_unix_ms', 'attempts',
  'queued_polls', 'safe_503_count', 'safe_503_reasons',
  'terminal_token_fingerprint', 'token_received', 'token_refreshes',
  'position_regressions', 'unexplained_display_increases',
  'display_increase_on_position_drop', 'eta_increase_on_position_drop',
  'unexplained_display_increase_on_position_drop', 'display_below_eta',
  'display_below_eta_near_head', 'correctness', 'timeline_complete',
]);
const ATTEMPT_FRAME_NESTED_FIELDS = Object.freeze({
  safe_503_contract: Object.freeze([
    'schema_version', 'waiting_room', 'waiting_room_schema', 'status',
    'reason', 'poll_source', 'poll_after_seconds', 'retry_after_seconds',
  ]),
  token_expiry_contract: Object.freeze([
    'contract', 'schema_version', 'status', 'reason', 'action',
    'response_token_present',
  ]),
  admission_contract: Object.freeze([
    'contract', 'path', 'sleep_seconds', 'success',
  ]),
});
const FLOW_FRAME_NESTED_FIELDS = Object.freeze({
  safe_503_reasons: Object.freeze([
    'background_coordinator_unavailable', 'waiting_room_unavailable',
    'claim_pending',
  ]),
  correctness: Object.freeze([
    'transport_error', 'unexpected_5xx', 'unexpected_status',
    'invalid_admission', 'invalid_503', 'replay_like', 'token_rejected',
    'invalid_token', 'invalid_queue_payload', 'invalid_poll_hint',
    'position_regression', 'unexplained_display_increase',
    'unexplained_display_increase_on_position_drop', 'display_below_eta',
    'display_below_eta_near_head', 'flow_deadline', 'flow_exhausted',
  ]),
});

// A structurally valid fail-closed 503 is an expected fault-lane response.
// Explicit metrics below still fail every malformed/unexpected 503.
http.setResponseCallback(http.expectedStatuses(200, 429, 503));

function textEnv(name, fallback = '') {
  const value = __ENV[name];
  return value === undefined ? fallback : String(value).trim();
}

function safeText(name, fallback = '', { required = false, maxLength = 128 } = {}) {
  const value = textEnv(name, fallback);
  if (required && value === '') throw new Error(`multi-queue-failover: ${name} is required`);
  if (value.length > maxLength || /[\r\n\0]/.test(value)) {
    throw new Error(`multi-queue-failover: ${name} contains an invalid value`);
  }
  return value;
}

function safeId(name, fallback = '', required = true) {
  const value = safeText(name, fallback, { required, maxLength: 96 });
  if (value && !/^[A-Za-z0-9][A-Za-z0-9._:-]*$/.test(value)) {
    throw new Error(`multi-queue-failover: ${name} must be a safe identifier`);
  }
  return value;
}

function durationSeconds(value) {
  const scale = { ms: 0.001, s: 1, m: 60, h: 3600 };
  const pattern = /(\d+(?:\.\d+)?)(ms|s|m|h)/g;
  let total = 0;
  let match;
  while ((match = pattern.exec(value)) !== null) {
    total += Number(match[1]) * scale[match[2]];
  }
  return total;
}

function durationEnv(name, fallback) {
  const value = textEnv(name, fallback);
  if (!/^(?:\d+(?:\.\d+)?(?:ms|s|m|h))+$/.test(value)
      || durationSeconds(value) <= 0) {
    throw new Error(`multi-queue-failover: ${name} must be a positive k6 duration`);
  }
  return value;
}

function numberEnv(name, fallback, {
  integer = false,
  minimum = Number.MIN_VALUE,
  maximum = 1000000,
} = {}) {
  const value = Number(textEnv(name, String(fallback)));
  if (!Number.isFinite(value) || (integer && !Number.isInteger(value))
      || value < minimum || value > maximum) {
    throw new Error(
      `multi-queue-failover: ${name} must be between ${minimum} and ${maximum}`,
    );
  }
  return value;
}

function baseUrl() {
  const value = safeText('BASE_URL', '', { required: true, maxLength: 512 });
  if (!/^https?:\/\/[^\s/?#]+(?::\d+)?(?:\/[^\s?#]*)?$/.test(value)
      || /\/\/[^/]*@/.test(value) || /[?#]/.test(value)) {
    throw new Error(
      'multi-queue-failover: BASE_URL must be an http(s) URL '
      + 'without credentials, query, or fragment',
    );
  }
  return value.replace(/\/+$/, '');
}

const BASE_URL = baseUrl();
const MAX_TARGETS = numberEnv('MAX_TARGETS', 10000, {
  integer: true,
  minimum: 2,
  maximum: 10000,
});
const TARGETS = parseTargets(__ENV.TARGETS_JSON || '', MAX_TARGETS);
if (TARGETS.length < 2) {
  throw new Error('multi-queue-failover: TARGETS_JSON must contain at least two owners');
}
if (TARGETS.some((target) => target.path.includes('?'))) {
  throw new Error(
    'multi-queue-failover: target paths must not contain a query string',
  );
}
if (TARGETS.some((target) => !OWNER_PATTERN.test(target.owner))) {
  throw new Error(
    'multi-queue-failover: every owner must be exact lowercase route-uuid:service-uuid',
  );
}
const LOAD_TARGETS = TARGETS;
const DISTRIBUTION_NAME = textEnv('DISTRIBUTION', 'uniform');
const ZIPF_EXPONENT = numberEnv('ZIPF_EXPONENT', 1.2, {
  minimum: Number.MIN_VALUE,
  maximum: 10,
});
const DISTRIBUTION = buildDistribution(
  LOAD_TARGETS,
  DISTRIBUTION_NAME,
  ZIPF_EXPONENT,
  textEnv('HOT_OWNER'),
);
const SELECTION_SEED = numberEnv('SELECTION_SEED', 20260720, {
  integer: true,
  minimum: 0,
  maximum: 0xffffffff,
});

const RUN_ID = safeId('RUN_ID');
const LABEL = safeId('LABEL', 'wr-mq-failover');
const FAILOVER_MODE = safeId('FAILOVER_MODE');
const FAILOVER_PROFILE = safeId('FAILOVER_PROFILE');
const HOST_HEADER = safeText('HOST_HEADER', '', { maxLength: 253 });
if (__ENV.LOG_FLOW_SUMMARY !== '1') {
  throw new Error(
    'multi-queue-failover: LOG_FLOW_SUMMARY=1 is mandatory (frames feed the verifier)',
  );
}

const RATE = numberEnv('RATE', 10, { integer: true, minimum: 1 });
const TIME_UNIT = durationEnv('TIME_UNIT', '1s');
const DURATION = durationEnv('DURATION', '10m');
const PRE_ALLOCATED_VUS = numberEnv('PRE_ALLOCATED_VUS', 300, {
  integer: true,
  minimum: 1,
  maximum: 100000,
});
const MAX_VUS = numberEnv('MAX_VUS', 1200, {
  integer: true,
  minimum: PRE_ALLOCATED_VUS,
  maximum: 100000,
});
const FLOW_DEADLINE = durationEnv('FLOW_DEADLINE', '3m');
const FLOW_DEADLINE_SECONDS = durationSeconds(FLOW_DEADLINE);
const REQUEST_TIMEOUT = durationEnv('REQUEST_TIMEOUT', '30s');
const GRACEFUL_STOP = durationEnv('GRACEFUL_STOP', '3m35s');
if (durationSeconds(GRACEFUL_STOP)
    < FLOW_DEADLINE_SECONDS + durationSeconds(REQUEST_TIMEOUT) + 5) {
  throw new Error(
    'multi-queue-failover: GRACEFUL_STOP must cover '
    + 'FLOW_DEADLINE + REQUEST_TIMEOUT + 5s',
  );
}
if (RATE * durationSeconds(DURATION) / durationSeconds(TIME_UNIT) < 1) {
  throw new Error(
    'multi-queue-failover: constant arrival profile must schedule at least one flow',
  );
}
const MAX_POLLS = numberEnv('MAX_POLLS', 240, {
  integer: true,
  minimum: 1,
  maximum: 100000,
});
const POLL_MIN = numberEnv('POLL_MIN', 0.05, {
  minimum: 0.001,
  maximum: 3600,
});
const POLL_CAP = numberEnv('POLL_CAP', 30, {
  minimum: POLL_MIN,
  maximum: 3600,
});
const CLAIM_WINDOW = numberEnv('CLAIM_WINDOW', 1, {
  integer: true,
  minimum: 1,
  maximum: 1000000,
});

export const options = {
  discardResponseBodies: false,
  scenarios: {
    multi_queue_failover: {
      executor: 'constant-arrival-rate',
      exec: 'flow',
      rate: RATE,
      timeUnit: TIME_UNIT,
      duration: DURATION,
      preAllocatedVUs: PRE_ALLOCATED_VUS,
      maxVUs: MAX_VUS,
      gracefulStop: GRACEFUL_STOP,
      tags: {
        benchmark: 'waiting-room-multi-queue-failover',
        failover_mode: FAILOVER_MODE,
        failover_profile: FAILOVER_PROFILE,
      },
    },
  },
  thresholds: {
    dropped_iterations: ['count<1'],
    http_req_failed: ['rate<0.000001'],
    wr_mq_failover_transport_error_total: ['count<1'],
    wr_mq_failover_unexpected_5xx_total: ['count<1'],
    wr_mq_failover_unexpected_status_total: ['count<1'],
    wr_mq_failover_invalid_admission_total: ['count<1'],
    wr_mq_failover_invalid_503_total: ['count<1'],
    wr_mq_failover_replay_like_total: ['count<1'],
    wr_mq_failover_token_rejected_total: ['count<1'],
    wr_mq_failover_invalid_token_total: ['count<1'],
    wr_mq_failover_invalid_queue_payload_total: ['count<1'],
    wr_mq_failover_invalid_poll_hint_total: ['count<1'],
    wr_mq_failover_position_regression_total: ['count<1'],
    wr_mq_failover_unexplained_display_increase_total: ['count<1'],
    wr_mq_failover_unexplained_display_increase_on_position_drop_total: ['count<1'],
    wr_mq_failover_display_below_eta_total: ['count<1'],
    wr_mq_failover_display_below_eta_near_head_total: ['count<1'],
    wr_mq_failover_flow_deadline_total: ['count<1'],
    wr_mq_failover_flow_exhausted_total: ['count<1'],
    wr_mq_failover_incomplete_total: ['count<1'],
    wr_mq_failover_correctness_failure_total: ['count<1'],
    wr_mq_failover_admitted_total: ['count>0'],
    // Every started flow contributes false and its sole finish contributes
    // true. Exact started=terminal therefore yields 0.5; any orphan is lower.
    wr_mq_failover_terminal_balance: ['rate>=0.5'],
  },
};

const flowStarted = new Counter('wr_mq_failover_flow_started_total');
const flowTerminal = new Counter('wr_mq_failover_flow_terminal_total');
const terminalBalance = new Rate('wr_mq_failover_terminal_balance');
const selection = new Counter('wr_mq_failover_selection_total');
const requests = new Counter('wr_mq_failover_requests_total');
const admitted = new Counter('wr_mq_failover_admitted_total');
const queued = new Counter('wr_mq_failover_queued_total');
const full = new Counter('wr_mq_failover_full_total');
const safe503 = new Counter('wr_mq_failover_safe_503_total');
const status200 = new Counter('wr_mq_failover_status_200_total');
const status429 = new Counter('wr_mq_failover_status_429_total');
const status503 = new Counter('wr_mq_failover_status_503_total');
const statusOther = new Counter('wr_mq_failover_status_other_total');
const queuedFlow = new Rate('wr_mq_failover_queued_flow_rate');
const flowDuration = new Trend('wr_mq_failover_flow_duration_seconds');
const queuedWait = new Trend('wr_mq_failover_queued_wait_seconds');
const pollsPerFlow = new Trend('wr_mq_failover_polls_per_flow');
const queuePosition = new Trend('wr_mq_failover_queue_position');
const initialPosition = new Trend('wr_mq_failover_initial_position');
const finalPosition = new Trend('wr_mq_failover_final_position');
const positionDrop = new Trend('wr_mq_failover_position_drop');
const etaSeconds = new Trend('wr_mq_failover_eta_seconds');
const displaySeconds = new Trend('wr_mq_failover_display_seconds');
const pollAfterSeconds = new Trend('wr_mq_failover_poll_after_seconds');
const safe503PollAfterSeconds = new Trend(
  'wr_mq_failover_safe_503_poll_after_seconds',
);
const etaUnknown = new Counter('wr_mq_failover_eta_unknown_total');
const tokenRefresh = new Counter('wr_mq_failover_token_refresh_total');
// Info only: polls re-sent once after a transport error (status 0).
const transportRetry = new Counter('wr_mq_failover_transport_retry_total');

// Any non-zero correctness counter invalidates the fault run. The safe-503
// counter above is deliberately not part of this map.
const transportError = new Counter('wr_mq_failover_transport_error_total');
const unexpected5xx = new Counter('wr_mq_failover_unexpected_5xx_total');
const unexpectedStatus = new Counter('wr_mq_failover_unexpected_status_total');
const invalidAdmission = new Counter('wr_mq_failover_invalid_admission_total');
const invalid503 = new Counter('wr_mq_failover_invalid_503_total');
const replayLike = new Counter('wr_mq_failover_replay_like_total');
const tokenRejected = new Counter('wr_mq_failover_token_rejected_total');
const invalidToken = new Counter('wr_mq_failover_invalid_token_total');
const invalidQueuePayload = new Counter(
  'wr_mq_failover_invalid_queue_payload_total',
);
const invalidPollHint = new Counter('wr_mq_failover_invalid_poll_hint_total');
const positionRegression = new Counter(
  'wr_mq_failover_position_regression_total',
);
const displayIncreaseOnPositionDrop = new Counter(
  'wr_mq_failover_display_increase_on_position_drop_total',
);
const etaIncreaseOnPositionDrop = new Counter(
  'wr_mq_failover_eta_increase_on_position_drop_total',
);
const unexplainedDisplayIncrease = new Counter(
  'wr_mq_failover_unexplained_display_increase_total',
);
const unexplainedDisplayIncreaseOnPositionDrop = new Counter(
  'wr_mq_failover_unexplained_display_increase_on_position_drop_total',
);
const displayBelowEta = new Counter('wr_mq_failover_display_below_eta_total');
const displayBelowEtaNearHead = new Counter(
  'wr_mq_failover_display_below_eta_near_head_total',
);
const flowDeadline = new Counter('wr_mq_failover_flow_deadline_total');
const flowExhausted = new Counter('wr_mq_failover_flow_exhausted_total');
const incomplete = new Counter('wr_mq_failover_incomplete_total');
const correctnessFailure = new Counter(
  'wr_mq_failover_correctness_failure_total',
);

const CORRECTNESS_METRICS = {
  transport_error: transportError,
  unexpected_5xx: unexpected5xx,
  unexpected_status: unexpectedStatus,
  invalid_admission: invalidAdmission,
  invalid_503: invalid503,
  replay_like: replayLike,
  token_rejected: tokenRejected,
  invalid_token: invalidToken,
  invalid_queue_payload: invalidQueuePayload,
  invalid_poll_hint: invalidPollHint,
  position_regression: positionRegression,
  unexplained_display_increase: unexplainedDisplayIncrease,
  unexplained_display_increase_on_position_drop:
    unexplainedDisplayIncreaseOnPositionDrop,
  display_below_eta: displayBelowEta,
  display_below_eta_near_head: displayBelowEtaNearHead,
  flow_deadline: flowDeadline,
  flow_exhausted: flowExhausted,
};

function isObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function hasOwn(value, name) {
  return isObject(value) && Object.prototype.hasOwnProperty.call(value, name);
}

function parseJson(bodyText) {
  try {
    const value = JSON.parse(bodyText || '');
    return { ok: isObject(value), value: isObject(value) ? value : null };
  } catch (_) {
    return { ok: false, value: null };
  }
}

function finiteNonNegative(value) {
  return typeof value === 'number' && Number.isFinite(value) && value >= 0
    ? value : undefined;
}

function finitePositive(value) {
  if (value === undefined || value === null || value === '') return undefined;
  const numeric = Number(value);
  return Number.isFinite(numeric) && numeric > 0 ? numeric : undefined;
}

function safeReason(value) {
  return typeof value === 'string' && /^[a-z][a-z0-9_]{0,63}$/.test(value)
    ? value : null;
}

function responseTokenPresent(body, headers) {
  const queue = isObject(body) && isObject(body.queue) ? body.queue : null;
  return hasOwn(body, 'queue_token')
    || (queue !== null && hasOwn(queue, 'token'))
    || responseHeaderValue(headers, 'X-Queue-Token') !== undefined;
}

function tokenFingerprint(token) {
  if (typeof token !== 'string' || token.length === 0) return null;
  return crypto.sha256(
    `waiting-room-failover-token.v1\0${RUN_ID}\0${token}`,
    'hex',
  );
}

function responseTokenFingerprint(body, headers) {
  const queue = isObject(body) && isObject(body.queue) ? body.queue : null;
  const candidates = [
    queue && queue.token,
    isObject(body) ? body.queue_token : null,
    responseHeaderValue(headers, 'X-Queue-Token'),
  ];
  const token = candidates.find(
    (value) => typeof value === 'string' && value.length > 0,
  );
  return tokenFingerprint(token);
}

function flag(state, name) {
  CORRECTNESS_METRICS[name].add(1, state.tags);
  correctnessFailure.add(1, state.tags);
  state.correctness[name] += 1;
}

function seedMetrics(tags) {
  admitted.add(0, tags);
  queued.add(0, tags);
  full.add(0, tags);
  safe503.add(0, tags);
  status200.add(0, tags);
  status429.add(0, tags);
  status503.add(0, tags);
  statusOther.add(0, tags);
  etaUnknown.add(0, tags);
  tokenRefresh.add(0, tags);
  transportRetry.add(0, tags);
  displayIncreaseOnPositionDrop.add(0, tags);
  etaIncreaseOnPositionDrop.add(0, tags);
  incomplete.add(0, tags);
  correctnessFailure.add(0, tags);
  Object.values(CORRECTNESS_METRICS).forEach((metric) => metric.add(0, tags));
}

function recordStatus(status, tags) {
  requests.add(1, tags);
  if (status === 200) status200.add(1, tags);
  else if (status === 429) status429.add(1, tags);
  else if (status === 503) status503.add(1, tags);
  else statusOther.add(1, tags);
}

function etaUnknownShape(body, headers, eta) {
  const shape = {
    eta_unknown_seconds_absent: !hasOwn(eta, 'seconds'),
    eta_unknown_display_absent: !hasOwn(eta, 'display_seconds'),
    eta_unknown_queue_absent: !hasOwn(eta, 'queue_seconds'),
    eta_unknown_processing_absent: !hasOwn(eta, 'processing_hint_seconds'),
    eta_unknown_legacy_body_absent: !hasOwn(body, 'estimated_wait_seconds'),
    eta_unknown_header_absent:
      responseHeaderValue(headers, 'X-Estimated-Wait') === undefined,
  };
  shape.eta_unknown_shape_valid = Boolean(eta && eta.known === false)
    && Object.values(shape).every((value) => value === true);
  return shape;
}

function queueTokens(body, headers) {
  const values = [];
  if (isObject(body.queue) && hasOwn(body.queue, 'token')) {
    values.push(body.queue.token);
  }
  if (hasOwn(body, 'queue_token')) values.push(body.queue_token);
  const headerToken = responseHeaderValue(headers, 'X-Queue-Token');
  if (headerToken !== undefined) values.push(headerToken);
  const valid = values.length > 0 && values.every(
    (value) => typeof value === 'string'
      && value.length > 0
      && value.length <= 8192
      && !/[\r\n\0]/.test(value),
  ) && values.every((value) => value === values[0]);
  return { valid, value: valid ? values[0] : null, present: values.length > 0 };
}

function pollHint(body, headers) {
  const poll = isObject(body.poll) ? body.poll : null;
  const bodyHint = poll && typeof poll.after_seconds === 'number'
    ? finitePositive(poll.after_seconds) : undefined;
  const preciseHint = finitePositive(responseHeaderValue(headers, 'X-Poll-After'));
  const retryHint = finitePositive(responseHeaderValue(headers, 'Retry-After'));
  const valid = bodyHint !== undefined
    && preciseHint !== undefined
    && retryHint !== undefined
    && Math.abs(bodyHint - preciseHint) <= 0.001
    && Math.abs(Math.ceil(bodyHint) - retryHint) <= 0.001;
  return { valid, value: valid ? bodyHint : null };
}

function recordQueued(bodyText, headers, state) {
  let hardFailure = false;
  const contract = classifyQueued429(429, headers, bodyText);
  if (!contract.valid) {
    if (contract.error === 'invalid_queue_token') {
      flag(state, 'invalid_token');
    }
    if (contract.error === 'invalid_poll_hint') {
      flag(state, 'invalid_poll_hint');
    }
    flag(state, 'invalid_queue_payload');
    hardFailure = true;
  }

  const position = contract.position;
  const positionValid = Number.isInteger(position) && position >= 1;
  const etaKnown = contract.eta_known;
  const etaValue = etaKnown === true ? contract.eta_seconds : undefined;
  const displayValue = etaKnown === true
    ? contract.display_seconds : undefined;
  if (etaKnown === false && contract.valid) {
    etaUnknown.add(1, state.tags);
  }

  const rise = classifyDisplayEtaRise(
    state.previousDisplay,
    displayValue,
    state.previousEta,
    etaValue,
  );
  if (rise.unexplainedDisplayRise) {
    flag(state, 'unexplained_display_increase');
    state.unexplainedDisplayIncreases += 1;
    hardFailure = true;
  }

  if (positionValid) {
    queuePosition.add(position, state.tags);
    if (state.initialPosition === null) {
      state.initialPosition = position;
      initialPosition.add(position, state.tags);
    }
    if (state.lastPosition !== null) {
      if (position > state.lastPosition) {
        flag(state, 'position_regression');
        state.positionRegressions += 1;
        hardFailure = true;
      } else if (position < state.lastPosition) {
        positionDrop.add(state.lastPosition - position, state.tags);
        if (rise.displayRose) {
          displayIncreaseOnPositionDrop.add(1, state.tags);
          state.displayIncreasesOnDrop += 1;
        }
        if (rise.etaRose) {
          etaIncreaseOnPositionDrop.add(1, state.tags);
          state.etaIncreasesOnDrop += 1;
        }
        if (rise.unexplainedDisplayRise) {
          unexplainedDisplayIncreaseOnPositionDrop.add(1, state.tags);
          state.unexplainedDisplayIncreasesOnDrop += 1;
          flag(state, 'unexplained_display_increase_on_position_drop');
          hardFailure = true;
        }
      }
    }
    state.lastPosition = position;
    state.minPosition = state.minPosition === null
      ? position : Math.min(state.minPosition, position);
    state.maxPosition = state.maxPosition === null
      ? position : Math.max(state.maxPosition, position);
  }

  if (etaValue !== undefined) {
    etaSeconds.add(etaValue, state.tags);
    if (state.initialEta === null) state.initialEta = etaValue;
    state.lastEta = etaValue;
  }
  if (displayValue !== undefined) {
    displaySeconds.add(displayValue, state.tags);
    if (state.initialDisplay === null) state.initialDisplay = displayValue;
    state.lastDisplay = displayValue;
  }
  if (etaKnown === true && etaValue !== undefined && displayValue !== undefined
      && displayValue + 0.001 < etaValue) {
    flag(state, 'display_below_eta');
    state.displayBelowEta += 1;
    hardFailure = true;
    if (positionValid && position <= CLAIM_WINDOW) {
      flag(state, 'display_below_eta_near_head');
      state.displayBelowEtaNearHead += 1;
    }
  }

  if (contract.valid) {
    pollAfterSeconds.add(contract.poll_after_seconds, state.tags);
  }
  if (typeof contract.token === 'string') {
    if (state.token !== null && state.token !== contract.token) {
      tokenRefresh.add(1, state.tags);
      state.tokenRefreshes += 1;
    }
    state.token = contract.token;
  }
  // A retryable 503 never reaches this assignment, so it cannot replace or
  // clear the latest queue token. Unknown ETA/display also preserves the most
  // recent numeric values, so a later rise cannot evade the monotonic oracle.
  if (displayValue !== undefined) state.previousDisplay = displayValue;
  if (etaValue !== undefined) state.previousEta = etaValue;

  return {
    ok: !hardFailure,
    delay: contract.valid
      ? Math.max(
        POLL_MIN,
        Math.min(POLL_CAP, contract.poll_after_seconds),
      ) : POLL_MIN,
    observation: {
      classification: contract.valid ? 'queued' : 'invalid_queue',
      validation_error: contract.error,
      reason: contract.reason,
      position: positionValid ? position : null,
      eta_known: etaKnown,
      eta_mode: contract.eta_mode,
      eta_unknown_shape_valid: etaKnown === false ? contract.valid : null,
      eta: etaValue === undefined ? null : etaValue,
      display: displayValue === undefined ? null : displayValue,
      queue_seconds: contract.queue_seconds,
      processing_hint_seconds: contract.processing_hint_seconds,
      poll_after: contract.poll_after_seconds,
      response_token_present: typeof contract.token === 'string',
      response_token_fingerprint: tokenFingerprint(contract.token),
    },
  };
}

function validateFull(body, headers) {
  const bodyReason = safeReason(body && body.reason);
  const headerReason = safeReason(
    responseHeaderValue(headers, 'X-Waiting-Room-Reason'),
  );
  const status = body && body.status;
  const headerStatus = responseHeaderValue(headers, 'X-Waiting-Room-Status');
  const reasonValid = bodyReason !== null
    && bodyReason === headerReason
    && (bodyReason === 'waiting_room_full' || bodyReason === 'capacity_full');
  const statusValid = (status === 'busy' || status === 'full')
    && (headerStatus === 'busy' || headerStatus === 'full');
  return {
    full: reasonValid,
    valid: reasonValid && statusValid && !responseTokenPresent(body, headers),
    reason: bodyReason,
  };
}

function frameNestedValue(row, field, nestedFields) {
  const value = row[field];
  const fields = nestedFields[field];
  if (fields === undefined || value === null) return value;
  if (!isObject(value)
      || Object.keys(value).length !== fields.length
      || !fields.every((name) => hasOwn(value, name))) {
    throw new Error(`multi-queue-failover: invalid framed nested ${field}`);
  }
  return fields.map((name) => value[name]);
}

function emitFailoverFrame(kind, row) {
  const fields = kind === 'A' ? ATTEMPT_FRAME_FIELDS : FLOW_FRAME_FIELDS;
  const nestedFields = kind === 'A'
    ? ATTEMPT_FRAME_NESTED_FIELDS : FLOW_FRAME_NESTED_FIELDS;
  if (Object.keys(row).length !== fields.length
      || !fields.every((name) => hasOwn(row, name))) {
    throw new Error(`multi-queue-failover: invalid framed ${kind} row`);
  }
  const payload = JSON.stringify(
    fields.map((field) => frameNestedValue(row, field, nestedFields)),
  );
  if (payload.length < 1
      || payload.length > FRAME_MAX_PAYLOAD_BYTES
      || !/^[\x20-\x7e]+$/.test(payload)) {
    throw new Error(`multi-queue-failover: framed ${kind} payload exceeds bounds`);
  }
  const encoded = encoding.b64encode(payload, 'rawurl');
  const partCount = Math.ceil(encoded.length / FRAME_CHUNK_CHARS);
  if (partCount < 1 || partCount > FRAME_MAX_PARTS) {
    throw new Error(`multi-queue-failover: framed ${kind} part count exceeds bounds`);
  }
  const digest = crypto.sha256(payload, 'hex');
  for (let offset = 0; offset < encoded.length; offset += FRAME_CHUNK_CHARS) {
    const part = Math.floor(offset / FRAME_CHUNK_CHARS) + 1;
    const chunk = encoded.slice(offset, offset + FRAME_CHUNK_CHARS);
    const message = `${FRAME_MARKER} ${kind} ${part}/${partCount} `
      + `${payload.length} ${digest} ${chunk}`;
    // k6 adds a short logfmt envelope. Keeping the marker itself <=912 ASCII
    // chars leaves a material margin below the writer's 1 KiB atomic chunk.
    if (message.length > FRAME_MAX_MESSAGE_CHARS) {
      throw new Error(`multi-queue-failover: framed ${kind} message exceeds bounds`);
    }
    console.log(message);
  }
}

function appendTimeline(state, sentAtMs, status, observation = {}) {
  const receivedAtMs = Date.now();
  const requestTokenFingerprint = observation.request_token_fingerprint || null;
  const responseTokenFingerprint = observation.response_token_fingerprint || null;
  const row = {
    schema_version: 1,
    harness: 'waiting-room-v5-http-multi-queue-failover',
    label: LABEL,
    run_id: RUN_ID,
    flow_id: state.flowId,
    owner: state.target.owner,
    path: state.target.path,
    started_at_unix_ms: state.startedAtMs,
    terminal_at_unix_ms: state.terminalAtMs,
    attempt: state.attempts,
    received_at_unix_ms: receivedAtMs,
    sent_at_unix_ms: sentAtMs,
    status,
    classification: observation.classification || 'unclassified',
    reason: observation.reason || null,
    validation_error: observation.validation_error || null,
    request_token_fingerprint: requestTokenFingerprint,
    response_token_fingerprint: responseTokenFingerprint,
    effective_token_fingerprint:
      responseTokenFingerprint || requestTokenFingerprint,
    safe_503_contract: observation.safe_503_contract || null,
    token_expiry_contract: observation.token_expiry_contract || null,
    admission_contract: observation.admission_contract || null,
    position: observation.position === undefined ? null : observation.position,
    eta_known: observation.eta_known === undefined ? null : observation.eta_known,
    eta_mode: observation.eta_mode || null,
    eta_seconds: observation.eta === undefined ? null : observation.eta,
    display_seconds:
      observation.display === undefined ? null : observation.display,
    queue_seconds:
      observation.queue_seconds === undefined ? null : observation.queue_seconds,
    processing_hint_seconds:
      observation.processing_hint_seconds === undefined
        ? null : observation.processing_hint_seconds,
    poll_after_seconds:
      observation.poll_after === undefined ? null : observation.poll_after,
  };
  emitFailoverFrame('A', row);
}

function logFlow(state, outcome, finalStatus) {
  // One invocation per finish(); token material and response bodies are never
  // included. The deterministic flow_id binds all fault records to this row.
  const row = {
    schema_version: 3,
    harness: 'waiting-room-v5-http-multi-queue-failover',
    label: LABEL,
    run_id: RUN_ID,
    failover_mode: FAILOVER_MODE,
    failover_profile: FAILOVER_PROFILE,
    flow_id: state.flowId,
    owner: state.target.owner,
    path: state.target.path,
    distribution: DISTRIBUTION_NAME,
    outcome,
    status: finalStatus,
    started_at_unix_ms: state.startedAtMs,
    terminal_at_unix_ms: state.terminalAtMs,
    attempts: state.attempts,
    queued_polls: state.queuedPolls,
    safe_503_count: state.safe503Count,
    safe_503_reasons: state.safe503Reasons,
    token_received: state.token !== null,
    terminal_token_fingerprint: tokenFingerprint(state.token),
    token_refreshes: state.tokenRefreshes,
    position_regressions: state.positionRegressions,
    unexplained_display_increases: state.unexplainedDisplayIncreases,
    display_increase_on_position_drop: state.displayIncreasesOnDrop,
    eta_increase_on_position_drop: state.etaIncreasesOnDrop,
    unexplained_display_increase_on_position_drop:
      state.unexplainedDisplayIncreasesOnDrop,
    display_below_eta: state.displayBelowEta,
    display_below_eta_near_head: state.displayBelowEtaNearHead,
    correctness: state.correctness,
    timeline_complete: true,
  };
  emitFailoverFrame('F', row);
}

function finish(state, outcome, finalStatus) {
  if (state.finished) return;
  state.finished = true;
  state.terminalAtMs = Date.now();
  const outcomeTags = { ...state.tags, outcome };
  flowTerminal.add(1, outcomeTags);
  terminalBalance.add(true, outcomeTags);
  queuedFlow.add(state.queuedPolls > 0, state.tags);
  pollsPerFlow.add(state.queuedPolls, state.tags);
  flowDuration.add((state.terminalAtMs - state.startedAtMs) / 1000, outcomeTags);
  if (state.firstQueuedAtMs !== null) {
    queuedWait.add(
      (state.terminalAtMs - state.firstQueuedAtMs) / 1000,
      outcomeTags,
    );
  }
  if (state.lastPosition !== null) {
    finalPosition.add(state.lastPosition, outcomeTags);
  }
  logFlow(state, outcome, finalStatus);
}

function newState(target, tags, iteration) {
  // iterationInTest is unique within the scenario, so identity is stable and
  // independent of VU scheduling or wall-clock values.
  const flowId = `mqf-${iteration}-${RUN_ID}-${LABEL}`.slice(0, 240);
  return {
    target,
    tags,
    flowId,
    clientId: flowId,
    startedAtMs: Date.now(),
    terminalAtMs: null,
    finished: false,
    token: null,
    tokenRefreshes: 0,
    transportRetries: 0,
    attempts: 0,
    queuedPolls: 0,
    safe503Count: 0,
    safe503Reasons: {
      background_coordinator_unavailable: 0,
      waiting_room_unavailable: 0,
      claim_pending: 0,
    },
    firstQueuedAtMs: null,
    initialPosition: null,
    lastPosition: null,
    minPosition: null,
    maxPosition: null,
    initialEta: null,
    lastEta: null,
    initialDisplay: null,
    lastDisplay: null,
    previousEta: undefined,
    previousDisplay: undefined,
    positionRegressions: 0,
    unexplainedDisplayIncreases: 0,
    displayIncreasesOnDrop: 0,
    etaIncreasesOnDrop: 0,
    unexplainedDisplayIncreasesOnDrop: 0,
    displayBelowEta: 0,
    displayBelowEtaNearHead: 0,
    correctness: Object.fromEntries(
      Object.keys(CORRECTNESS_METRICS).map((name) => [name, 0]),
    ),
  };
}

function remainingFlowSeconds(state) {
  return FLOW_DEADLINE_SECONDS - (Date.now() - state.startedAtMs) / 1000;
}

function sleepWithinDeadline(state, delay) {
  sleep(Math.max(0, Math.min(delay, remainingFlowSeconds(state))));
}

export function flow() {
  const iteration = exec.scenario.iterationInTest;
  // Use the global iteration only: target selection is reproducible even when
  // k6 allocates a different VU to a flow after a fault. The first exact
  // rotated cycle proves pre-fault coverage for all queues.
  const randomUnit = deterministicUnit(SELECTION_SEED, 1, iteration);
  const target = LOAD_TARGETS[selectCoveredTargetIndex(
    DISTRIBUTION,
    randomUnit,
    iteration,
    SELECTION_SEED,
  )];
  const tags = {
    owner: target.owner,
    path: target.path,
    distribution: DISTRIBUTION_NAME,
    failover_mode: FAILOVER_MODE,
    failover_profile: FAILOVER_PROFILE,
  };
  const state = newState(target, tags, iteration);
  seedMetrics(tags);
  selection.add(1, tags);
  flowStarted.add(1, tags);
  terminalBalance.add(false, tags);

  for (let attempt = 0; attempt < MAX_POLLS; attempt += 1) {
    if (remainingFlowSeconds(state) <= 0) {
      flag(state, 'flow_deadline');
      incomplete.add(1, tags);
      finish(state, 'flow_deadline', null);
      return;
    }

    state.attempts += 1;
    let sentAtMs = Date.now();
    const tokenBeforeRequest = state.token;
    const sentTokenPresent = tokenBeforeRequest !== null;
    const requestTokenFingerprint = tokenFingerprint(tokenBeforeRequest);
    const headers = {
      Accept: 'application/json',
      'X-Client-ID': state.clientId,
    };
    const host = target.host || HOST_HEADER;
    if (host) headers.Host = host;
    if (tokenBeforeRequest) headers['X-Queue-Token'] = tokenBeforeRequest;
    const sendPoll = () => http.get(`${BASE_URL}${target.path}`, {
      headers,
      timeout: REQUEST_TIMEOUT,
      redirects: 0,
      tags: { ...tags, name: `wr-mq-failover:${target.owner}` },
    });
    let response = sendPoll();
    // A browser re-sends a poll that died on the wire. One retry per poll, with
    // the same queue token, and only for a poll (a first request has no token
    // and a retry could open a second queue entry). Reported as info. The
    // failed try is a request of its own for k6 (requests, http_req_failed),
    // so it gets its own attempt frame, classified transport_retried.
    if (Number(response.status || 0) === 0 && sentTokenPresent
        && remainingFlowSeconds(state) > 0) {
      recordStatus(0, tags);
      appendTimeline(state, sentAtMs, 0, {
        classification: 'transport_retried',
        sent_token_present: sentTokenPresent,
        request_token_fingerprint: requestTokenFingerprint,
      });
      transportRetry.add(1, tags);
      state.transportRetries += 1;
      state.attempts += 1;
      sentAtMs = Date.now();
      response = sendPoll();
    }
    const status = Number(response.status || 0);
    recordStatus(status, tags);

    if (status === 200) {
      const admission = classifyAdmission200(
        status,
        response.headers,
        response.body,
        target.path,
      );
      appendTimeline(state, sentAtMs, status, {
        classification: admission.admitted ? 'admitted' : 'invalid_admission',
        validation_error: admission.error,
        admission_contract: admission.contract,
        sent_token_present: sentTokenPresent,
        request_token_fingerprint: requestTokenFingerprint,
      });
      if (!admission.admitted) {
        flag(state, 'invalid_admission');
        incomplete.add(1, tags);
        finish(state, 'invalid_admission', status);
        return;
      }
      admitted.add(1, tags);
      finish(state, 'admitted', status);
      return;
    }

    if (status === 503) {
      const classification = classifyFailClosed503(
        status,
        response.headers,
        response.body,
      );
      appendTimeline(state, sentAtMs, status, {
        classification: classification.retryable
          ? 'safe_503' : 'invalid_503',
        reason: classification.reason,
        safe_503: classification.retryable,
        validation_error: classification.error,
        poll_after: classification.poll_after_seconds,
        sent_token_present: sentTokenPresent,
        response_token_present: classification.response_token_present,
        request_token_fingerprint: requestTokenFingerprint,
        response_token_fingerprint: responseTokenFingerprint(
          null,
          response.headers,
        ),
        safe_503_contract: classification.contract,
      });
      if (!classification.retryable) {
        if (classification.replay_like) flag(state, 'replay_like');
        flag(state, 'invalid_503');
        incomplete.add(1, tags);
        finish(state, 'invalid_fail_closed_503', status);
        return;
      }

      // The exact token value is deliberately not logged. A safe 503 bypasses
      // the queue recorder, so the token and all queue oracles remain intact.
      const tokenBeforeFault = state.token;
      safe503.add(1, { ...tags, reason: classification.reason });
      safe503PollAfterSeconds.add(
        classification.poll_after_seconds,
        { ...tags, reason: classification.reason },
      );
      state.safe503Count += 1;
      state.safe503Reasons[classification.reason] += 1;
      if (state.token !== tokenBeforeFault) {
        flag(state, 'replay_like');
        incomplete.add(1, tags);
        finish(state, 'fault_mutated_token', status);
        return;
      }
      sleepWithinDeadline(
        state,
        Math.max(
          POLL_MIN,
          Math.min(POLL_CAP, classification.poll_after_seconds),
        ),
      );
      continue;
    }

    if (status === 429) {
      const parsed = parseJson(response.body);
      if (!parsed.ok) {
        appendTimeline(state, sentAtMs, status, {
          classification: 'invalid_queue',
          validation_error: 'invalid_json_body',
          sent_token_present: sentTokenPresent,
          response_token_present: responseTokenPresent(null, response.headers),
          request_token_fingerprint: requestTokenFingerprint,
          response_token_fingerprint: responseTokenFingerprint(
            null,
            response.headers,
          ),
        });
        flag(state, 'invalid_queue_payload');
        incomplete.add(1, tags);
        finish(state, 'invalid_queue_response', status);
        return;
      }

      const fullResult = validateFull(parsed.value, response.headers);
      if (fullResult.full) {
        appendTimeline(state, sentAtMs, status, {
          classification: fullResult.valid ? 'full' : 'invalid_full',
          reason: fullResult.reason,
          sent_token_present: sentTokenPresent,
          response_token_present: responseTokenPresent(
            parsed.value,
            response.headers,
          ),
          request_token_fingerprint: requestTokenFingerprint,
          response_token_fingerprint: responseTokenFingerprint(
            parsed.value,
            response.headers,
          ),
        });
        if (!fullResult.valid) {
          if (responseTokenPresent(parsed.value, response.headers)) {
            flag(state, 'replay_like');
          }
          flag(state, 'invalid_queue_payload');
          incomplete.add(1, tags);
          finish(state, 'invalid_full_response', status);
          return;
        }
        full.add(1, tags);
        finish(state, 'full', status);
        return;
      }

      queued.add(1, tags);
      state.queuedPolls += 1;
      if (state.firstQueuedAtMs === null) state.firstQueuedAtMs = sentAtMs;
      const queuedResult = recordQueued(response.body, response.headers, state);
      appendTimeline(state, sentAtMs, status, {
        ...queuedResult.observation,
        sent_token_present: sentTokenPresent,
        request_token_fingerprint: requestTokenFingerprint,
      });
      if (!queuedResult.ok) {
        incomplete.add(1, tags);
        finish(state, 'queue_invariant_failure', status);
        return;
      }
      sleepWithinDeadline(state, queuedResult.delay);
      continue;
    }

    if (status === 410) {
      const expired = classifyExpired410(
        status,
        response.headers,
        response.body,
      );
      appendTimeline(state, sentAtMs, status, {
        classification: expired.valid
          ? 'token_expired' : 'invalid_token_expired',
        reason: expired.reason,
        validation_error: expired.error,
        sent_token_present: sentTokenPresent,
        response_token_present: expired.response_token_present,
        request_token_fingerprint: requestTokenFingerprint,
        response_token_fingerprint: responseTokenFingerprint(
          null,
          response.headers,
        ),
        token_expiry_contract: expired.contract,
      });
      if (expired.replay_like) flag(state, 'replay_like');
      if (!expired.valid || !sentTokenPresent) flag(state, 'invalid_token');
      flag(state, 'token_rejected');
      incomplete.add(1, tags);
      finish(
        state,
        expired.valid && sentTokenPresent
          ? 'token_expired' : 'invalid_token_expired',
        status,
      );
      return;
    }

    appendTimeline(state, sentAtMs, status, {
      classification: status === 0 ? 'transport_error' : 'unexpected_status',
      sent_token_present: sentTokenPresent,
      response_token_present: responseTokenPresent(null, response.headers),
      request_token_fingerprint: requestTokenFingerprint,
      response_token_fingerprint: responseTokenFingerprint(
        null,
        response.headers,
      ),
    });
    if (status === 0) flag(state, 'transport_error');
    if (status >= 500 && status <= 599) flag(state, 'unexpected_5xx');
    if (sentTokenPresent && [400, 401, 403].includes(status)) {
      flag(state, 'token_rejected');
    }
    flag(state, 'unexpected_status');
    incomplete.add(1, tags);
    finish(state, status === 0 ? 'transport_error' : 'unexpected_status', status);
    return;
  }

  flag(state, 'flow_exhausted');
  incomplete.add(1, tags);
  finish(state, 'max_polls', null);
}

function metricCount(data, name) {
  const metric = data && data.metrics && data.metrics[name];
  const count = metric && metric.values && metric.values.count;
  return Number.isFinite(count) ? count : null;
}

export function handleSummary(data) {
  const started = metricCount(data, 'wr_mq_failover_flow_started_total');
  const terminal = metricCount(data, 'wr_mq_failover_flow_terminal_total');
  const accounting = {
    started,
    terminal,
    equal: started !== null && terminal !== null && started === terminal,
    admitted: metricCount(data, 'wr_mq_failover_admitted_total'),
    queued_responses: metricCount(data, 'wr_mq_failover_queued_total'),
    safe_503_responses: metricCount(data, 'wr_mq_failover_safe_503_total'),
    full_responses: metricCount(data, 'wr_mq_failover_full_total'),
    transport_retries: metricCount(data, 'wr_mq_failover_transport_retry_total'),
    correctness_failures: metricCount(
      data,
      'wr_mq_failover_correctness_failure_total',
    ),
  };
  const manifest = {
    schema_version: 5,
    harness: 'waiting-room-v5-http-multi-queue-failover',
    label: LABEL,
    run_id: RUN_ID,
    base_url: BASE_URL,
    host_header: HOST_HEADER || null,
    failover_mode: FAILOVER_MODE,
    failover_profile: FAILOVER_PROFILE,
    executor: 'constant-arrival-rate',
    rate: RATE,
    time_unit: TIME_UNIT,
    duration: DURATION,
    pre_allocated_vus: PRE_ALLOCATED_VUS,
    max_vus: MAX_VUS,
    graceful_stop: GRACEFUL_STOP,
    flow_deadline: FLOW_DEADLINE,
    request_timeout: REQUEST_TIMEOUT,
    max_polls: MAX_POLLS,
    poll_min_seconds: POLL_MIN,
    poll_cap_seconds: POLL_CAP,
    claim_window: CLAIM_WINDOW,
    distribution: DISTRIBUTION_NAME,
    zipf_exponent: DISTRIBUTION_NAME === 'zipf' ? ZIPF_EXPONENT : null,
    hot_owner: DISTRIBUTION_NAME === 'one-hot' ? textEnv('HOT_OWNER') : null,
    selection_seed: SELECTION_SEED,
    target_count: LOAD_TARGETS.length,
    targets: LOAD_TARGETS,
    admission_contract: 'rig-sleep3.v1',
    raw_attempt_schema: 'waiting-room.mq-failover-attempt.v1',
    retryable_503_reasons: [
      'background_coordinator_unavailable',
      'waiting_room_unavailable',
      'claim_pending',
    ],
    flow_accounting: accounting,
  };
  const output = {
    stdout: `MQ_FAILOVER_MANIFEST_JSON ${JSON.stringify(manifest)}\n`
      + `MQ_FAILOVER_ACCOUNTING_JSON ${JSON.stringify(accounting)}\n`
      + '###K6_SUMMARY_JSON_START###\n'
      + `${JSON.stringify(data, null, 2)}\n`
      + '###K6_SUMMARY_JSON_END###\n',
  };
  if (__ENV.SUMMARY_OUT) {
    output[__ENV.SUMMARY_OUT] = JSON.stringify(data, null, 2);
  }
  if (__ENV.MANIFEST_OUT) {
    output[__ENV.MANIFEST_OUT] = JSON.stringify(manifest, null, 2);
  }
  return output;
}
