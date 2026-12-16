import assert from 'node:assert/strict';
import { sanitizeUnexpectedBody } from './log-sanitizer.mjs';

const json = sanitizeUnexpectedBody(JSON.stringify({
  queue: { token: 'queue-secret', position: 4 },
  queue_token: 'legacy-secret',
  authorization: 'Bearer auth-secret',
  nested: { api_key: 'key-secret', password: 'password-secret', safe: 'visible' },
}), 1000);

for (const secret of ['queue-secret', 'legacy-secret', 'auth-secret', 'key-secret', 'password-secret']) {
  assert.equal(json.includes(secret), false, `leaked JSON secret: ${secret}`);
}
assert.equal(json.includes('visible'), true);
assert.equal(json.includes('[REDACTED]'), true);

const raw = sanitizeUnexpectedBody(
  'queue_token="raw-secret" Authorization: Bearer bearer-secret password="pw-secret"',
  1000,
);
for (const secret of ['raw-secret', 'bearer-secret', 'pw-secret']) {
  assert.equal(raw.includes(secret), false, `leaked raw secret: ${secret}`);
}

console.log('log sanitizer: PASS');
