"""Lean parser for the k6 workload's MQ_FRAME_V1 output.

A frame is a JSON array (field order fixed by the k6 script) that is
base64url-encoded (no padding) and split into <=128 parts, one log line each:

    MQ_FRAME_V1 <A|F> <part>/<total> <payload_len> <sha256_hex> <chunk>

k6 wraps console output in logfmt (``time=... level=info msg="..."``); the
marker is searched anywhere in the line, so raw and wrapped logs both work.
Parts of different frames may interleave. Each assembled payload is checked
against its declared length and SHA-256 before it is decoded.
"""
import base64
import hashlib
import json
import re

FRAME_RE = re.compile(
    r"MQ_FRAME_V1 ([AF]) (\d{1,3})/(\d{1,3}) (\d{1,6}) ([0-9a-f]{64}) ([A-Za-z0-9_-]+)")
ACCOUNTING_RE = re.compile(r"MQ_FAILOVER_ACCOUNTING_JSON (\{.*?\})(?:\"|\s*$)")

ATTEMPT_FIELDS = (
    "schema_version", "harness", "label", "run_id", "flow_id", "owner",
    "path", "started_at_unix_ms", "terminal_at_unix_ms", "attempt",
    "received_at_unix_ms", "sent_at_unix_ms", "status", "classification",
    "reason", "validation_error", "request_token_fingerprint",
    "response_token_fingerprint", "effective_token_fingerprint",
    "safe_503_contract", "token_expiry_contract", "admission_contract",
    "position", "eta_known", "eta_mode", "eta_seconds", "display_seconds",
    "queue_seconds", "processing_hint_seconds", "poll_after_seconds",
)
FLOW_FIELDS = (
    "schema_version", "harness", "label", "run_id", "failover_mode",
    "failover_profile", "flow_id", "owner", "path", "distribution", "outcome",
    "status", "started_at_unix_ms", "terminal_at_unix_ms", "attempts",
    "queued_polls", "safe_503_count", "safe_503_reasons",
    "terminal_token_fingerprint", "token_received", "token_refreshes",
    "position_regressions", "unexplained_display_increases",
    "display_increase_on_position_drop", "eta_increase_on_position_drop",
    "unexplained_display_increase_on_position_drop", "display_below_eta",
    "display_below_eta_near_head", "correctness", "timeline_complete",
)
# Trailing nested counters added later (claim_pending: plugin 2b); older k6
# output omits them.
OPTIONAL_TRAILING = {"safe_503_reasons": 1}

NESTED = {
    "A": {
        "safe_503_contract": (
            "schema_version", "waiting_room", "waiting_room_schema", "status",
            "reason", "poll_source", "poll_after_seconds", "retry_after_seconds"),
        "token_expiry_contract": (
            "contract", "schema_version", "status", "reason", "action",
            "response_token_present"),
        "admission_contract": ("contract", "path", "sleep_seconds", "success"),
    },
    "F": {
        "safe_503_reasons": (
            "background_coordinator_unavailable", "waiting_room_unavailable",
            "claim_pending"),
        "correctness": (
            "transport_error", "unexpected_5xx", "unexpected_status",
            "invalid_admission", "invalid_503", "replay_like", "token_rejected",
            "invalid_token", "invalid_queue_payload", "invalid_poll_hint",
            "position_regression", "unexplained_display_increase",
            "unexplained_display_increase_on_position_drop", "display_below_eta",
            "display_below_eta_near_head", "flow_deadline", "flow_exhausted"),
    },
}


def _decode(kind, payload):
    fields = ATTEMPT_FIELDS if kind == "A" else FLOW_FIELDS
    values = json.loads(payload)
    if not isinstance(values, list) or len(values) != len(fields):
        raise ValueError("field count mismatch")
    row = dict(zip(fields, values))
    for name, sub in NESTED[kind].items():
        val = row.get(name)
        if val is None:
            continue
        if isinstance(val, list) and len(val) == len(sub) - OPTIONAL_TRAILING.get(name, 0):
            # Output of a k6 script older than the trailing counters: they were 0.
            val = val + [0] * (len(sub) - len(val))
        if not isinstance(val, list) or len(val) != len(sub):
            raise ValueError("nested %s mismatch" % name)
        row[name] = dict(zip(sub, val))
    return row


def parse_lines(lines):
    """Return dict(attempts=[...], flows=[...], errors=[...], accounting=obj|None)."""
    pending = {}
    attempts, flows, errors = [], [], []
    accounting = None
    for lineno, line in enumerate(lines, 1):
        if "MQ_FAILOVER_ACCOUNTING_JSON" in line:
            m = ACCOUNTING_RE.search(line.replace('\\"', '"'))
            if m:
                try:
                    accounting = json.loads(m.group(1))
                except ValueError:
                    errors.append("line %d: bad accounting json" % lineno)
        if "MQ_FRAME_V1" not in line:
            continue
        m = FRAME_RE.search(line)
        if not m:
            errors.append("line %d: malformed frame line" % lineno)
            continue
        kind, part, total, length, digest, chunk = m.groups()
        part, total, length = int(part), int(total), int(length)
        if not 1 <= part <= total <= 128:
            errors.append("line %d: bad part %d/%d" % (lineno, part, total))
            continue
        key = (kind, digest, length, total)
        parts = pending.setdefault(key, {})
        if part in parts:
            errors.append("line %d: duplicate part %d of %s" % (lineno, part, digest[:12]))
            continue
        parts[part] = chunk
        if len(parts) < total:
            continue
        del pending[key]
        encoded = "".join(parts[i] for i in range(1, total + 1))
        try:
            raw = base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4))
            if len(raw) != length:
                raise ValueError("length %d != %d" % (len(raw), length))
            if hashlib.sha256(raw).hexdigest() != digest:
                raise ValueError("sha256 mismatch")
            row = _decode(kind, raw.decode("ascii"))
        except (ValueError, UnicodeDecodeError) as exc:
            errors.append("frame %s: %s" % (digest[:12], exc))
            continue
        (attempts if kind == "A" else flows).append(row)
    for (kind, digest, _, total), parts in pending.items():
        errors.append("frame %s %s incomplete: %d/%d parts" % (kind, digest[:12], len(parts), total))
    return {"attempts": attempts, "flows": flows, "errors": errors, "accounting": accounting}


def parse_file(path):
    with open(path, errors="replace") as fh:
        return parse_lines(fh)


def encode_frame(kind, row, chunk_chars=816):
    """Inverse of parse (used by tests to build fixtures)."""
    fields = ATTEMPT_FIELDS if kind == "A" else FLOW_FIELDS
    values = []
    for name in fields:
        val = row[name]
        sub = NESTED[kind].get(name)
        if sub is not None and val is not None:
            val = [val[s] for s in sub]
        values.append(val)
    payload = json.dumps(values, separators=(",", ":")).encode("ascii")
    enc = base64.urlsafe_b64encode(payload).decode().rstrip("=")
    digest = hashlib.sha256(payload).hexdigest()
    chunks = [enc[i:i + chunk_chars] for i in range(0, len(enc), chunk_chars)]
    return ['time="t" level=info msg="MQ_FRAME_V1 %s %d/%d %d %s %s" source=console'
            % (kind, i + 1, len(chunks), len(payload), digest, c)
            for i, c in enumerate(chunks)]
