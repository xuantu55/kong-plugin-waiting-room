const SENSITIVE_KEY = /(authorization|auth|token|secret|password|passwd|cookie|api[_-]?key)/i;

function redactValue(value, key, depth) {
  if (SENSITIVE_KEY.test(String(key || ''))) {
    return '[REDACTED]';
  }
  if (depth > 12 || value === null || typeof value !== 'object') {
    return value;
  }
  if (Array.isArray(value)) {
    return value.map((item) => redactValue(item, '', depth + 1));
  }

  const clean = {};
  for (const childKey of Object.keys(value)) {
    clean[childKey] = redactValue(value[childKey], childKey, depth + 1);
  }
  return clean;
}

function redactRawText(text) {
  return text
    .replace(/\bBearer\s+[A-Za-z0-9._~+/=-]+/gi, 'Bearer [REDACTED]')
    .replace(/("[^"\\]*(?:\\.[^"\\]*)*(?:token|secret|password|passwd|authorization|api[_-]?key)[^"\\]*"\s*:\s*")([^"\\]*(?:\\.[^"\\]*)*)"/gi,
      '$1[REDACTED]"')
    .replace(/\b([A-Za-z0-9_-]*(?:token|secret|password|passwd|authorization|api[_-]?key)[A-Za-z0-9_-]*)\s*([:=])\s*(?:"[^"]*"|'[^']*'|[^\s,;}]+)/gi,
      '$1$2[REDACTED]');
}

export function sanitizeUnexpectedBody(rawBody, limit = 300) {
  const raw = String(rawBody || '');
  let sanitized;
  try {
    sanitized = JSON.stringify(redactValue(JSON.parse(raw), '', 0));
  } catch (_) {
    sanitized = redactRawText(raw);
  }

  const safeLimit = isFinite(limit) && limit > 0 ? Math.floor(limit) : 300;
  return sanitized.replace(/\s+/g, ' ').slice(0, safeLimit);
}
