// k6-throughput-check.js — Regular waiting-room throughput verification.
//
// This script follows the full client flow:
//   1. Send a normal request.
//   2. If Kong returns 429 with body.queue.token, poll with X-Queue-Token.
//   3. Count a request as admitted only when the flow reaches HTTP 200.
//
// Env:
//   BASE_URL       default http://lb:8000
//   URL_PATH       default /example/
//   HOST_HEADER    optional Host header override for internal-cluster service URLs
//   AUTHORIZATION_HEADER optional full Authorization header value
//   BASIC_AUTH_USERNAME/BASIC_AUTH_PASSWORD optional Basic auth credentials
//   VUS            default 30
//   DURATION       default 60s
//   GRACEFUL_STOP  default 30s; raise for full polling flows so queued users drain
//   EXECUTOR       constant-vus (default) or constant-arrival-rate
//   RATE           iteration arrival rate when EXECUTOR=constant-arrival-rate
//   TIME_UNIT      time unit for RATE, default 1s
//   PRE_ALLOCATED_VUS pre-allocated VUs for constant-arrival-rate
//   MAX_VUS        max VUs for constant-arrival-rate
//   POLL_INTERVAL  default 0.5 seconds
//   MAX_RETRIES    default 240
//   THINK_TIME     default 0.01 seconds
//   RESPECT_RETRY_AFTER default false, sleep using X-Poll-After/Retry-After header on 429
//   RETRY_AFTER_FACTOR default 1.0, multiply X-Poll-After/Retry-After before sleeping
//   RETRY_AFTER_MIN default 0, optional minimum sleep when respecting Retry-After
//   MAX_RETRIES_EXHAUSTED_IS_ERROR default true; set false for overload
//                    pressure cases where unfinished queued flows are expected
//   OTHER_STATUS_SAMPLE_RATE default 0; log sampled unexpected HTTP responses
//   OTHER_STATUS_BODY_LIMIT  default 300; max response body chars in sampled log
//   ALLOW_503      default false; treat 503 as expected fail-closed behavior
//                  for Redis timeout/failure-mode gates
//   MIN_ADMITTED   optional absolute admitted-flow floor; fails k6 threshold if missed
//   MIN_ADMITTED_RATE optional admitted-flow/s floor; converted to count from DURATION
//   PARTITION_HEADER_NAME optional header name for partitioned waiting-room tests
//   PARTITION_COUNT default 0; when >0, sends PARTITION_HEADER_NAME=p<N> based on VU id

import http from 'k6/http';
import encoding from 'k6/encoding';
import exec from 'k6/execution';
import { check, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';
import { sanitizeUnexpectedBody } from './log-sanitizer.mjs';

const admitted = new Counter('admitted');
const flowsStarted = new Counter('flows_started');
const admittedInWindow = new Counter('admitted_in_window');
const directAdmitted = new Counter('direct_admitted');
const pollingAdmitted = new Counter('polling_admitted');
const queued = new Counter('queued');
const rejected = new Counter('rejected');
const stillQueued = new Counter('still_queued');
const retryAfterUsed = new Counter('retry_after_used');
const tokenExpired = new Counter('token_expired');
const unexpectedErrors = new Counter('unexpected_errors');
const maxRetriesExhausted = new Counter('max_retries_exhausted');
const httpStatus200 = new Counter('http_status_200');
const httpStatus429 = new Counter('http_status_429');
const httpStatus410 = new Counter('http_status_410');
const httpStatus503 = new Counter('http_status_503');
const httpStatusOther = new Counter('http_status_other');
const httpStatus0 = new Counter('http_status_0');
const httpStatus400 = new Counter('http_status_400');
const httpStatus401 = new Counter('http_status_401');
const httpStatus403 = new Counter('http_status_403');
const httpStatus404 = new Counter('http_status_404');
const httpStatus408 = new Counter('http_status_408');
const httpStatus409 = new Counter('http_status_409');
const httpStatus422 = new Counter('http_status_422');
const httpStatus499 = new Counter('http_status_499');
const httpStatus500 = new Counter('http_status_500');
const httpStatus502 = new Counter('http_status_502');
const httpStatus504 = new Counter('http_status_504');
const etaObserved = new Counter('eta_observed');
const etaMissing = new Counter('eta_missing');
const etaModeSharedRedis = new Counter('eta_mode_shared_redis');
const etaModeRecentWindow = new Counter('eta_mode_recent_window');
const etaModeHeuristic = new Counter('eta_mode_heuristic');
const etaModeOther = new Counter('eta_mode_other');
const errors = new Rate('errors');
const pollRetries = new Trend('poll_retries');
const retryAfterDelay = new Trend('retry_after_delay');
const etaSeconds = new Trend('eta_seconds');
const queuePosition = new Trend('queue_position');
const backendActive = new Trend('backend_active');
const backendMaxActive = new Trend('backend_max_active');
const admissionElapsedSeconds = new Trend('admission_elapsed_seconds');

const BASE = __ENV.BASE_URL || 'http://lb:8000';
const URL_PATH = __ENV.URL_PATH || '/example/';
const HOST_HEADER = __ENV.HOST_HEADER || '';
const AUTHORIZATION_HEADER = __ENV.AUTHORIZATION_HEADER || '';
const BASIC_AUTH_USERNAME = __ENV.BASIC_AUTH_USERNAME || '';
const BASIC_AUTH_PASSWORD = __ENV.BASIC_AUTH_PASSWORD || '';
const VUS = parseInt(__ENV.VUS || '30');
const DURATION = __ENV.DURATION || '60s';
const GRACEFUL_STOP = __ENV.GRACEFUL_STOP || '30s';
const EXECUTOR = (__ENV.EXECUTOR || 'constant-vus').toLowerCase();
const RATE = parseFloat(__ENV.RATE || '0');
const TIME_UNIT = __ENV.TIME_UNIT || '1s';
const PRE_ALLOCATED_VUS = parseInt(__ENV.PRE_ALLOCATED_VUS || `${Math.max(VUS, 50)}`);
const MAX_VUS = parseInt(__ENV.MAX_VUS || `${Math.max(PRE_ALLOCATED_VUS, VUS, 200)}`);
const POLL_INTERVAL = parseFloat(__ENV.POLL_INTERVAL || '0.5');
const MAX_RETRIES = parseInt(__ENV.MAX_RETRIES || '240');
const THINK_TIME = parseFloat(__ENV.THINK_TIME || '0.01');
const RESPECT_RETRY_AFTER = (__ENV.RESPECT_RETRY_AFTER || 'false').toLowerCase() === 'true';
const RETRY_AFTER_FACTOR = parseFloat(__ENV.RETRY_AFTER_FACTOR || '1');
const RETRY_AFTER_MIN = parseFloat(__ENV.RETRY_AFTER_MIN || '0');
const MAX_RETRIES_EXHAUSTED_IS_ERROR = (__ENV.MAX_RETRIES_EXHAUSTED_IS_ERROR || 'true').toLowerCase() === 'true';
const OTHER_STATUS_SAMPLE_RATE = parseFloat(__ENV.OTHER_STATUS_SAMPLE_RATE || '0');
const OTHER_STATUS_BODY_LIMIT = parseInt(__ENV.OTHER_STATUS_BODY_LIMIT || '300');
const ALLOW_503 = (__ENV.ALLOW_503 || 'false').toLowerCase() === 'true';
const MIN_ADMITTED = parseInt(__ENV.MIN_ADMITTED || '0');
const MIN_ADMITTED_RATE = parseFloat(__ENV.MIN_ADMITTED_RATE || '0');
const PARTITION_HEADER_NAME = __ENV.PARTITION_HEADER_NAME || '';
const PARTITION_COUNT = parseInt(__ENV.PARTITION_COUNT || '0');

function durationToSeconds(value) {
  const raw = String(value || '').trim();
  const match = raw.match(/^([0-9]+(?:\.[0-9]+)?)(ms|s|m|h)?$/);
  if (!match) return 0;
  const n = parseFloat(match[1]);
  const unit = match[2] || 's';
  if (unit === 'ms') return n / 1000;
  if (unit === 'm') return n * 60;
  if (unit === 'h') return n * 3600;
  return n;
}

const LOAD_WINDOW_SECONDS = durationToSeconds(DURATION);

function recordAdmissionTiming() {
  const startMs = Number(exec.scenario.startTime);
  const elapsedSeconds = isFinite(startMs) && startMs > 0
    ? Math.max(0, (Date.now() - startMs) / 1000)
    : 0;
  admissionElapsedSeconds.add(elapsedSeconds);
  if (elapsedSeconds <= LOAD_WINDOW_SECONDS) {
    admittedInWindow.add(1);
  }
}

const minAdmittedFloor = MIN_ADMITTED > 0
  ? MIN_ADMITTED
  : (MIN_ADMITTED_RATE > 0
    ? Math.floor(MIN_ADMITTED_RATE * durationToSeconds(DURATION))
    : 0);

if (!['constant-vus', 'constant-arrival-rate'].includes(EXECUTOR)) {
  throw new Error(`unsupported EXECUTOR=${EXECUTOR}; use constant-vus or constant-arrival-rate`);
}

if (EXECUTOR === 'constant-arrival-rate' && (!isFinite(RATE) || RATE <= 0)) {
  throw new Error('RATE must be > 0 when EXECUTOR=constant-arrival-rate');
}

function buildAuthorizationHeader() {
  if (AUTHORIZATION_HEADER) return AUTHORIZATION_HEADER;
  if (BASIC_AUTH_USERNAME || BASIC_AUTH_PASSWORD) {
    return `Basic ${encoding.b64encode(`${BASIC_AUTH_USERNAME}:${BASIC_AUTH_PASSWORD}`)}`;
  }
  return '';
}

const AUTH_HEADER = buildAuthorizationHeader();

const thresholds = {
  errors: ['rate<0.05'],
};

if (minAdmittedFloor > 0) {
  thresholds.admitted = [`count>=${minAdmittedFloor}`];
}

const scenario = EXECUTOR === 'constant-arrival-rate'
  ? {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: TIME_UNIT,
      duration: DURATION,
      gracefulStop: GRACEFUL_STOP,
      preAllocatedVUs: PRE_ALLOCATED_VUS,
      maxVUs: MAX_VUS,
    }
  : {
      executor: 'constant-vus',
      vus: VUS,
      duration: DURATION,
      gracefulStop: GRACEFUL_STOP,
    };

export const options = {
  scenarios: { load: scenario },
  thresholds,
  summaryTrendStats: ['avg', 'min', 'med', 'p(90)', 'p(95)', 'p(99)', 'max'],
};

function readToken(res) {
  const body = readJsonBody(res);
  const bodyToken = readBodyPath(body, 'queue.token') || body.queue_token;
  if (bodyToken) return String(bodyToken);

  const headerToken = res.headers['X-Queue-Token'];
  return headerToken ? String(headerToken) : '';
}

function readRetryAfterDelay(res) {
  if (!RESPECT_RETRY_AFTER) return POLL_INTERVAL;

  const body = readJsonBody(res);
  const bodyDelay = readBodyPath(body, 'poll.after_seconds');
  const raw = bodyDelay !== undefined && bodyDelay !== null && bodyDelay !== ''
    ? bodyDelay
    : readHeader(res, ['X-Poll-After', 'Retry-After']);
  if (!raw) return POLL_INTERVAL;

  const parsed = parseFloat(raw);
  if (!isFinite(parsed) || parsed <= 0) return POLL_INTERVAL;

  let delay = parsed * (isFinite(RETRY_AFTER_FACTOR) && RETRY_AFTER_FACTOR > 0 ? RETRY_AFTER_FACTOR : 1);
  if (isFinite(RETRY_AFTER_MIN) && RETRY_AFTER_MIN > 0 && delay < RETRY_AFTER_MIN) {
    delay = RETRY_AFTER_MIN;
  }

  retryAfterUsed.add(1);
  retryAfterDelay.add(delay);
  return delay;
}

function readJsonBody(res) {
  try {
    return JSON.parse(res.body || '{}');
  } catch (_) {
    return {};
  }
}

function readBodyPath(body, path) {
  if (!body || typeof body !== 'object') return undefined;
  let value = body;
  for (const part of String(path).split('.')) {
    if (!value || typeof value !== 'object') return undefined;
    value = value[part];
  }
  return value;
}

function readHeader(res, headerNames) {
  for (const name of headerNames) {
    const raw = res.headers[name];
    if (raw !== undefined && raw !== null && raw !== '') {
      return raw;
    }
  }

  const wanted = headerNames.map((name) => String(name).toLowerCase());
  for (const key of Object.keys(res.headers || {})) {
    const idx = wanted.indexOf(String(key).toLowerCase());
    if (idx >= 0) {
      const raw = res.headers[key];
      if (raw !== undefined && raw !== null && raw !== '') {
        return raw;
      }
    }
  }
  return null;
}

function readWaitingRoomStatus(res) {
  const body = readJsonBody(res);
  return String(readBodyPath(body, 'status')
    || readHeader(res, ['X-Waiting-Room-Status'])
    || '').toLowerCase();
}

function readNumericDiagnostic(res, headerNames, bodyNames) {
  const body = readJsonBody(res);
  for (const name of bodyNames) {
    const raw = readBodyPath(body, name);
    if (raw !== undefined && raw !== null && raw !== '') {
      const parsed = parseFloat(raw);
      if (isFinite(parsed)) return parsed;
    }
  }

  const rawHeader = readHeader(res, headerNames);
  if (rawHeader !== null) {
    const parsed = parseFloat(rawHeader);
    if (isFinite(parsed)) return parsed;
  }

  return null;
}

function recordQueuedDiagnostics(res) {
  const wrStatus = readWaitingRoomStatus(res);
  if (wrStatus && wrStatus !== 'queued') {
    return false;
  }

  const eta = readNumericDiagnostic(res,
    ['X-Estimated-Wait'],
    ['eta.seconds', 'estimated_wait_seconds', 'estimated_wait']);
  if (eta !== null && eta >= 0) {
    etaObserved.add(1);
    etaSeconds.add(eta);
    const body = readJsonBody(res);
    const etaMode = String(readBodyPath(body, 'eta.mode')
      || readHeader(res, ['X-Waiting-Room-ETA-Mode'])
      || '').toLowerCase();
    if (etaMode === 'shared-redis-ewma') {
      etaModeSharedRedis.add(1);
    } else if (etaMode === 'recent-window') {
      etaModeRecentWindow.add(1);
    } else if (etaMode.indexOf('heuristic') === 0) {
      etaModeHeuristic.add(1);
    } else {
      etaModeOther.add(1);
    }
  } else {
    etaMissing.add(1);
  }

  const position = readNumericDiagnostic(res,
    ['X-Queue-Position'],
    ['queue.position', 'position', 'queue_position']);
  if (position !== null && position >= 0) {
    queuePosition.add(position);
  }

  return true;
}

function recordBackendDiagnostics(res) {
  const body = readJsonBody(res);
  const active = parseFloat(body.backend_active);
  if (isFinite(active)) {
    backendActive.add(active);
  }

  const maxActive = parseFloat(body.backend_max_active);
  if (isFinite(maxActive)) {
    backendMaxActive.add(maxActive);
  }
}

function requestParams(extraHeaders = {}) {
  const headers = AUTH_HEADER
    ? { Authorization: AUTH_HEADER, ...extraHeaders }
    : { ...extraHeaders };
  if (HOST_HEADER) headers.Host = HOST_HEADER;
  if (PARTITION_HEADER_NAME && PARTITION_COUNT > 0) {
    const vu = (__VU || 1);
    headers[PARTITION_HEADER_NAME] = `p${((vu - 1) % PARTITION_COUNT) + 1}`;
  }
  return { headers };
}

function recordHttpStatus(status) {
  if (status === 200) {
    httpStatus200.add(1);
  } else if (status === 429) {
    httpStatus429.add(1);
  } else if (status === 410) {
    httpStatus410.add(1);
  } else if (status === 503) {
    httpStatus503.add(1);
  } else {
    httpStatusOther.add(1);
    if (status === 0) httpStatus0.add(1);
    else if (status === 400) httpStatus400.add(1);
    else if (status === 401) httpStatus401.add(1);
    else if (status === 403) httpStatus403.add(1);
    else if (status === 404) httpStatus404.add(1);
    else if (status === 408) httpStatus408.add(1);
    else if (status === 409) httpStatus409.add(1);
    else if (status === 422) httpStatus422.add(1);
    else if (status === 499) httpStatus499.add(1);
    else if (status === 500) httpStatus500.add(1);
    else if (status === 502) httpStatus502.add(1);
    else if (status === 504) httpStatus504.add(1);
  }
}

function maybeLogUnexpectedResponse(res, phase, attempt = 0) {
  if (!isFinite(OTHER_STATUS_SAMPLE_RATE) || OTHER_STATUS_SAMPLE_RATE <= 0) return;
  if (Math.random() > OTHER_STATUS_SAMPLE_RATE) return;

  const bodyLimit = isFinite(OTHER_STATUS_BODY_LIMIT) && OTHER_STATUS_BODY_LIMIT > 0
    ? OTHER_STATUS_BODY_LIMIT
    : 300;
  const body = sanitizeUnexpectedBody(res.body, bodyLimit);
  const position = res.headers['X-Queue-Position'] || '';
  const retryAfter = readHeader(res, ['X-Poll-After', 'Retry-After']) || '';
  const traceId = res.headers['X-B3-Traceid'] || res.headers['X-Request-Id'] || res.headers['X-Kong-Request-Id'] || '';
  console.warn(`unexpected_response phase=${phase} attempt=${attempt} status=${res.status} position=${position} retry_after=${retryAfter} trace=${traceId} body="${body}"`);
}

export default function () {
  // Emit explicit zero samples so integrity-strict benchmark parsers can
  // distinguish a real zero from a missing/corrupt summary metric.
  unexpectedErrors.add(0);
  tokenExpired.add(0);
  maxRetriesExhausted.add(0);
  flowsStarted.add(1);
  admittedInWindow.add(0);

  let res = http.get(`${BASE}${URL_PATH}`, requestParams());
  recordHttpStatus(res.status);
  const transportOk = check(res, { 'transport ok': (r) => r.status !== 0 });
  if (!transportOk) {
    errors.add(true);
    unexpectedErrors.add(1);
    sleep(THINK_TIME);
    return;
  }

  if (res.status === 200) {
    recordBackendDiagnostics(res);
    admitted.add(1);
    recordAdmissionTiming();
    directAdmitted.add(1);
    pollRetries.add(0);
    errors.add(false);
    sleep(THINK_TIME);
    return;
  }

  if (res.status !== 429) {
    if (res.status === 503 && ALLOW_503) {
      errors.add(false);
      sleep(THINK_TIME);
      return;
    }
    maybeLogUnexpectedResponse(res, 'initial');
    errors.add(true);
    unexpectedErrors.add(1);
    sleep(THINK_TIME);
    return;
  }

  const token = readToken(res);
  if (!token) {
    // 429 without token means queue full/rejected, not queued.
    rejected.add(1);
    errors.add(false);
    sleep(THINK_TIME);
    return;
  }

  queued.add(1);
  recordQueuedDiagnostics(res);
  let queueToken = token;
  let nextPollDelay = readRetryAfterDelay(res);

  for (let attempt = 1; attempt <= MAX_RETRIES; attempt++) {
    sleep(nextPollDelay);
    const headers = { 'X-Queue-Token': queueToken };
    res = http.get(`${BASE}${URL_PATH}`, requestParams(headers));
    recordHttpStatus(res.status);

    if (res.status === 200) {
      recordBackendDiagnostics(res);
      admitted.add(1);
      recordAdmissionTiming();
      pollingAdmitted.add(1);
      pollRetries.add(attempt);
      errors.add(false);
      sleep(THINK_TIME);
      return;
    }

    if (res.status === 429) {
      const wrStatus = readWaitingRoomStatus(res);
      const newToken = readToken(res);
      if (wrStatus && wrStatus !== 'queued' && !newToken) {
        rejected.add(1);
        errors.add(false);
        pollRetries.add(attempt);
        sleep(THINK_TIME);
        return;
      }

      stillQueued.add(1);
      recordQueuedDiagnostics(res);
      if (newToken) queueToken = newToken;
      nextPollDelay = readRetryAfterDelay(res);
      continue;
    }

    if (res.status === 410) {
      tokenExpired.add(1);
      errors.add(true);
      pollRetries.add(attempt);
      sleep(THINK_TIME);
      return;
    }

    if (res.status === 503 && ALLOW_503) {
      errors.add(false);
      pollRetries.add(attempt);
      sleep(THINK_TIME);
      return;
    }

    unexpectedErrors.add(1);
    errors.add(true);
    pollRetries.add(attempt);
    maybeLogUnexpectedResponse(res, 'poll', attempt);
    sleep(THINK_TIME);
    return;
  }

  maxRetriesExhausted.add(1);
  if (MAX_RETRIES_EXHAUSTED_IS_ERROR) {
    unexpectedErrors.add(1);
    errors.add(true);
  } else {
    errors.add(false);
  }
  pollRetries.add(MAX_RETRIES);
  sleep(THINK_TIME);
}

export function handleSummary(data) {
  const m = (n) => data.metrics[n] ? data.metrics[n].values : null;
  const fmt = (value, digits = 0, fallback = '?') =>
    value == null ? fallback : value.toFixed(digits);
  const durationSec = (data.state && data.state.testRunDurationMs)
    ? data.state.testRunDurationMs / 1000
    : 1;
  const a = m('admitted') ? m('admitted').count : 0;
  const fs = m('flows_started') ? m('flows_started').count : 0;
  const aiw = m('admitted_in_window') ? m('admitted_in_window').count : 0;
  const da = m('direct_admitted') ? m('direct_admitted').count : 0;
  const pa = m('polling_admitted') ? m('polling_admitted').count : 0;
  const q = m('queued') ? m('queued').count : 0;
  const r = m('rejected') ? m('rejected').count : 0;
  const sq = m('still_queued') ? m('still_queued').count : 0;
  const rau = m('retry_after_used') ? m('retry_after_used').count : 0;
  const te = m('token_expired') ? m('token_expired').count : 0;
  const ue = m('unexpected_errors') ? m('unexpected_errors').count : 0;
  const mre = m('max_retries_exhausted') ? m('max_retries_exhausted').count : 0;
  const s200 = m('http_status_200') ? m('http_status_200').count : 0;
  const s429 = m('http_status_429') ? m('http_status_429').count : 0;
  const s410 = m('http_status_410') ? m('http_status_410').count : 0;
  const s503 = m('http_status_503') ? m('http_status_503').count : 0;
  const sOther = m('http_status_other') ? m('http_status_other').count : 0;
  const statusCounts = [0, 400, 401, 403, 404, 408, 409, 422, 499, 500, 502, 504]
    .map((status) => {
      const values = m(`http_status_${status}`);
      return `HTTP ${status}:           ${values ? values.count : 0}`;
    })
    .join('\n');
  const rps = m('http_reqs') ? m('http_reqs').rate : 0;
  const dur = data.metrics.http_req_duration && data.metrics.http_req_duration.values;
  const pr = m('poll_retries');
  const rad = m('retry_after_delay');
  const eta = m('eta_seconds');
  const qp = m('queue_position');
  const etaOk = m('eta_observed') ? m('eta_observed').count : 0;
  const etaMiss = m('eta_missing') ? m('eta_missing').count : 0;
  const etaShared = m('eta_mode_shared_redis') ? m('eta_mode_shared_redis').count : 0;
  const etaRecent = m('eta_mode_recent_window') ? m('eta_mode_recent_window').count : 0;
  const etaHeuristic = m('eta_mode_heuristic') ? m('eta_mode_heuristic').count : 0;
  const etaOther = m('eta_mode_other') ? m('eta_mode_other').count : 0;
  const ba = m('backend_active');
  const bma = m('backend_max_active');
  const aes = m('admission_elapsed_seconds');
  const drainSeconds = Math.max(0, (aes && aes.max ? aes.max : 0) - LOAD_WINDOW_SECONDS);

  return { stdout: `
=== THROUGHPUT CHECK ===
Base URL:          ${BASE}${URL_PATH}
Host header:       ${HOST_HEADER || '(default)'}
Authorization:     ${AUTH_HEADER ? '(set)' : '(not set)'}
VUs:               ${VUS}
Duration:          ${DURATION}
Graceful stop:     ${GRACEFUL_STOP}
Executor:          ${EXECUTOR}
Arrival rate:      ${EXECUTOR === 'constant-arrival-rate' ? `${RATE}/${TIME_UNIT}` : '(n/a)'}
Pre/max VUs:       ${EXECUTOR === 'constant-arrival-rate' ? `${PRE_ALLOCATED_VUS}/${MAX_VUS}` : '(n/a)'}
Poll interval:     ${POLL_INTERVAL}s
Respect Retry-After: ${RESPECT_RETRY_AFTER}
Retry-After factor:${RETRY_AFTER_FACTOR}
Retry-After min:   ${RETRY_AFTER_MIN}s
Max retries error: ${MAX_RETRIES_EXHAUSTED_IS_ERROR}
Allow 503:        ${ALLOW_503}
Min admitted floor:${minAdmittedFloor}

Admitted flows:    ${a}  (${(a / durationSec).toFixed(2)} flows/s)
Flows started:     ${fs}
Admitted in window:${aiw}
Drain seconds:     ${drainSeconds.toFixed(3)}s
  direct:          ${da}
  after polling:   ${pa}
Queued flows:      ${q}
Still-queued polls: ${sq}
Poll hint used:    ${rau}
Queue-full rejects:${r}
Token expired:     ${te}
Unexpected errors: ${ue}
Max retries exhausted:${mre}

HTTP status breakdown:
HTTP 200:          ${s200}
HTTP 429:          ${s429}
HTTP 410:          ${s410}
HTTP 503:          ${s503}
HTTP other:        ${sOther}
${statusCounts}

HTTP request rate: ${rps.toFixed(1)} req/s
p50 HTTP latency:  ${fmt(dur && dur['med'])}ms
p95 HTTP latency:  ${fmt(dur && dur['p(95)'])}ms
p99 HTTP latency:  ${fmt(dur && dur['p(99)'])}ms
Poll retries avg:  ${fmt(pr && pr['avg'], 2)}
Poll retries p95:  ${fmt(pr && pr['p(95)'])}
Poll hint avg:     ${fmt(rad && rad['avg'], 2)}s
Poll hint p95:     ${fmt(rad && rad['p(95)'], 2)}s
ETA samples:       ${etaOk} observed, ${etaMiss} missing
ETA mode shared:   ${etaShared}
ETA mode recent:   ${etaRecent}
ETA mode heuristic:${etaHeuristic}
ETA mode other:    ${etaOther}
ETA avg:           ${fmt(eta && eta['avg'], 2)}s
ETA p95:           ${fmt(eta && eta['p(95)'], 2)}s
ETA p99:           ${fmt(eta && eta['p(99)'], 2)}s
Position avg:      ${fmt(qp && qp['avg'], 2)}
Position p95:      ${fmt(qp && qp['p(95)'], 2)}
Position p99:      ${fmt(qp && qp['p(99)'], 2)}
Backend active avg:${fmt(ba && ba['avg'], 2)}
Backend active p95:${fmt(ba && ba['p(95)'], 2)}
Backend active max:${fmt(ba && ba['max'], 2)}
Backend max_active max:${fmt(bma && bma['max'], 2)}
	` };
}
