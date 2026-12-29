// The browser client tools/fake-server/client.js against scripted answers: one case for each rule of the client contract in the
// README of the plugin, then what only a browser has: more tabs, calls at the same time, a logout in the middle.
// usage: node --test spec/waiting-room/e2e/client.test.mjs     (Node 20.19 or later)
import assert from "node:assert/strict";
import { afterEach, beforeEach, test } from "node:test";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";
import { GaveUp, LoginRequired, WaitingRoom } from "../../../tools/fake-server/client.js";

const QUEUE = "http://kong.test/queue", API = "http://kong.test/api";
const eq = assert.deepEqual;
setFlagsFromString("--expose-gc");
const gc = runInNewContext("gc");
const collect = async () => { for (let i = 0; i < 3; i++) { await new Promise((go) => setTimeout(go, 2)); gc(); } };
let script, seen, slept, events, storage, stray;

class Storage {
  #all = new Map();
  getItem(k) { return this.#all.get(k) ?? null; }
  setItem(k, v) { this.#all.set(k, String(v)); }
  removeItem(k) { this.#all.delete(k); }
}
beforeEach(() => { [script, seen, slept, events, storage, stray] = [[], [], [], [], new Storage(), []]; });
afterEach(() => eq(stray, [], "requests that nobody expected"));      // the client takes an error thrown at it for a lost connection

const answer = (status, body, headers = {}) => () => new Response(typeof body === "string" ? body : JSON.stringify(body), { status, headers });
const ours = (status, body, source = "waiting-room") => answer(status, { schema_version: 1, source, ...body },
  body.retry ? { "Retry-After": String(Math.ceil(body.retry.after_seconds)) } : {});
const waiting = (after = 2.5, ticket, position = 9, eta = 4) =>
  ours(200, { status: "waiting", position, eta_seconds: eta, retry: { after_seconds: after }, ...(ticket && { ticket }) });
const admitted = (pass = "p1") => ours(200, { status: "admitted", pass, pass_expires_in: 600 });
const error = (status, reason, after = 1.2, source) => ours(status, { status: "error", reason, retry: { after_seconds: after } }, source);
// An answer of another plugin: no source, and a body that must not be believed.
const bare = (status, header) => answer(status, { message: "no", retry: { after_seconds: 0.1 } }, header ? { "Retry-After": header } : {});
const lost = () => { throw new TypeError("Failed to fetch"); };
const OK = answer(200, { from: "backend" });

async function send(request) {
  request.signal.throwIfAborted();
  seen.push([request.method, new URL(request.url).pathname, request.headers.get("X-Waiting-Room-Ticket"), request.headers.get("X-Waiting-Room-Pass")]);
  if (!script.length) stray.push(seen.at(-1));
  return (script.shift() ?? lost)(request);
}
const open = (more = {}) => new WaitingRoom({
  queueUrl: QUEUE, user: "alice", storage, fetch: send, onEvent: (e) => events.push(e),
  sleep: async (s, signal) => { signal.throwIfAborted(); slept.push(s); }, ...more,
});
const play = (...answers) => { script = answers; seen = []; slept = []; events = []; };
// What another tab of the same user writes and sees.
const place = (user, queue = QUEUE) => "waiting-room:" + JSON.stringify([queue, user]);
// Here as { ticket, pass }, with an array for more than one ticket; the storage has { tickets: [...], pass }.
const hold = ({ ticket = [], ...rest }, user = "alice") => storage.setItem(place(user), JSON.stringify({ tickets: [ticket].flat(), ...rest }));
const held = (user = "alice") => {
  const all = JSON.parse(storage.getItem(place(user)));
  if (!all) return null;
  const { tickets, ...rest } = all;
  return { ...(tickets.length && { ticket: tickets.length > 1 ? tickets : tickets[0] }), ...rest };
};
// Runs it with `request` as the locks of the browser.
async function withLock(request, run) {
  const before = Object.getOwnPropertyDescriptor(globalThis, "navigator");
  Object.defineProperty(globalThis, "navigator", { value: { locks: { request } }, configurable: true });
  try {
    return await run();
  } finally {
    delete globalThis.navigator;
    if (before) Object.defineProperty(globalThis, "navigator", before);
  }
}
// The lock of another tab, held until `free`. `asked` comes when the client stands in line for it.
function heldLock() {
  let free, came;
  const lock = new Promise((go) => { free = go; }), asked = new Promise((go) => { came = go; });
  return { free, asked, request: async (name, step) => { came(); await lock; return step(); } };
}
const done = () => eq(script.length, 0, "answers that nobody asked for");
const told = (type) => events.filter((e) => e.type === type);

test("rule 1: a new ticket replaces the old one, and a pass ends the ticket", async () => {
  play(waiting(1, "t1"), waiting(), waiting(1, "t2"), waiting(), admitted());
  await open().enter();
  eq(seen.map((x) => [x[0], x[2]]), [["POST", null], ["GET", "t1"], ["GET", "t1"], ["GET", "t2"], ["GET", "t2"]]);
  eq(held(), { pass: "p1" });
  done();
});

test("rule 2: it waits exactly after_seconds, also when that is 0", async () => {
  play(waiting(7.8, "t1"), waiting(0), admitted());
  await open().enter();
  eq(slept, [7.8, 0]);
});

test("rule 3: after a reload it asks at once with what it saved", async () => {
  hold({ ticket: "t1" });
  play(admitted(), OK, OK);
  eq((await open().fetch(API)).status, 200);
  eq((await open().fetch(API)).status, 200);
  eq([seen, slept], [[["GET", "/queue", "t1", null], ["GET", "/api", null, "p1"], ["GET", "/api", null, "p1"]], []]);
});

test("rules 4 to 6: place and time are shown as told, also unknown, and a paused queue keeps its own pace", async () => {
  play(waiting(8.1, "t1", 900, null), ...Array(11).fill(waiting(8.1, undefined, 20, 3)), waiting(190, undefined, 0, 190), admitted());
  await open().enter();
  eq([told("waiting")[0], told("waiting")[12]], [{ type: "waiting", position: 900, eta_seconds: null }, { type: "waiting", position: 0, eta_seconds: 190 }]);
  eq(slept, [...Array(12).fill(8.1), 190]);
});

test("rule 7: a busy guard gets the same request again, body too, with the same pass", async () => {
  hold({ pass: "p1" });
  const bodies = [], keep = (next) => async (request) => { bodies.push([request.method, await request.text()]); return next(); };
  play(keep(error(429, "capacity", 1.7, "backend-guard")), keep(error(503, "guard_unavailable", 2.2, "backend-guard")), keep(OK));
  const response = await open().fetch(API, { method: "POST", body: '{"a":1}' });
  eq([response.status, await response.json()], [200, { from: "backend" }]);
  eq([bodies, slept, held()], [Array(3).fill(["POST", '{"a":1}']), [1.7, 2.2], { pass: "p1" }]);
  eq(seen.map((x) => x[3]), ["p1", "p1", "p1"]);
});

test("rule 8: a 429 without a source follows the header and keeps all", async () => {
  hold({ ticket: "t1" });
  play(bare(429, "3"), bare(429), admitted(), bare(429, "4"), bare(429), OK);
  await open().fetch(API);
  eq(seen, [...Array(3).fill(["GET", "/queue", "t1", null]), ...Array(3).fill(["GET", "/api", null, "p1"])]);
  eq([slept[0], slept[2]], [3, 4]);
  assert.ok([slept[1], slept[3]].every((s) => s >= 5 && s <= 7), String(slept));
});

test("rule 8: a strange error or no connection keeps the ticket; from the API it goes to the caller", async () => {
  hold({ ticket: "t1" });
  play(bare(502), lost, bare(404, "2"), answer(503, "<html>", { "Retry-After": "8" }), admitted(), bare(500), lost, error(403, "new_reason"));
  const room = open();
  eq((await room.fetch(API)).status, 500);
  eq(seen.slice(0, 5).map((x) => x[2]), Array(5).fill("t1"));
  eq(slept.slice(2), [2, 8]);
  await assert.rejects(room.fetch(API), TypeError);
  const refused = await room.fetch(API);
  eq([refused.status, (await refused.json()).reason, held()], [403, "new_reason", { pass: "p1" }]);
  play(bare(503, "1"));
  eq([(await room.fetch(API)).status, slept], [503, []]);
});

test("rule 8: a 401 asks for a login and keeps all; the login is read again for each request", async () => {
  for (const state of [{ ticket: "t1" }, { pass: "p1" }]) for (const no of [bare(401), error(401, "identity_missing")]) {
    hold(state);
    let token = 1;
    const tokens = [], keep = (next) => (request) => { tokens.push(request.headers.get("Authorization")); return next(); };
    const room = open({ auth: async () => ({ Authorization: "Bearer " + token }) });
    play(keep(no));
    await assert.rejects(room.fetch(API), LoginRequired);
    eq(held(), state);
    token = 2;
    play(...(state.pass ? [] : [keep(admitted())]), keep(OK));
    eq((await room.fetch(API)).status, 200);
    eq([tokens[0], tokens.at(-1), seen.filter((x) => x[0] === "POST")], ["Bearer 1", "Bearer 2", []]);
  }
});

test("rule 11: nothing of another user is sent or changed, and a logout deletes both", async () => {
  hold({ ticket: "t1", pass: "p1" });
  play(admitted("p2"));
  const bob = open({ user: "bob" });
  await bob.enter();
  eq([seen, held(), held("bob")], [[["POST", "/queue", null, null]], { ticket: "t1", pass: "p1" }, { pass: "p2" }]);
  bob.signOut();
  eq([held(), held("bob")], [{ ticket: "t1", pass: "p1" }, null]);
  open().signOut();
  eq(held(), null);
  for (const user of [undefined, null, ""]) assert.throws(() => open({ user }), TypeError);
});

test("a refused pass is dropped, then it waits, then it takes a number", async () => {
  for (const reason of ["pass_missing", "pass_expired", "pass_invalid"]) {
    hold({ pass: "old" });
    const order = [];
    play(error(403, reason, 1.3), admitted("new"), OK);
    eq((await open({ sleep: async (s) => order.push([s, seen.length, held()]) }).fetch(API)).status, 200);
    eq([seen, order], [[["GET", "/api", null, "old"], ["POST", "/queue", null, null], ["GET", "/api", null, "new"]], [[1.3, 1, {}]]]);
  }
});

test("an expired ticket takes a new number and is told; an invalid one is replaced once", async () => {
  hold({ ticket: "t1" });
  play(error(410, "ticket_expired", 1.1), waiting(1, "t2"), error(400, "ticket_invalid"), waiting(1, "t3"), error(400, "ticket_invalid"));
  await assert.rejects(open().enter(), GaveUp);
  eq(seen.map((x) => [x[0], x[2]]), [["GET", "t1"], ["POST", null], ["GET", "t2"], ["POST", null], ["GET", "t3"]]);
  eq(told("ticket_expired").length, 1);
  done();
});

test("tabs whose tickets are all refused give up in any order, and do not take numbers for ever", async () => {
  // Something on the way takes the header off: a tab finds, and drops, the number that another one has just taken.
  let state = 1;
  const random = (n) => (state = (state * 48271) % 2147483647) % n;
  const orders = [["a", "a", "b", "b"], ["a", "b"], ...Array.from({ length: 200 }, () => Array.from({ length: 4 + random(5) }, () => "abc"[random(3)]))];
  for (const order of orders) {
    const turn = {}, ended = {};
    let count = 0;
    storage = new Storage();
    const server = async (request) => (++count, request.method === "POST" ? waiting(1, "t" + count) : error(400, "ticket_invalid"))();
    const start = (name) => open({ fetch: server, sleep: () => new Promise((go) => { turn[name] = go; }) }).enter().catch((e) => { ended[name] = e.name; });
    for (let i = 0; i < 40; i++) for (const name of order) {
      if (ended[name]) continue;
      if (turn[name]) turn[name](); else start(name);
      for (let k = 0; k < 12; k++) await new Promise(setImmediate);
    }
    eq([order, ended, count <= 30], [order, Object.fromEntries(order.map((name) => [name, "GaveUp"])), true], count + " requests");
  }
});

test("a dead end is reported and keeps the ticket; a full queue is waited out", async () => {
  hold({ ticket: "t1" });
  play(...Array(5).fill(lost));
  await assert.rejects(open().enter(), GaveUp);
  eq(held(), { ticket: "t1" });
  hold({});
  play(...Array(9).fill(error(503, "queue_full", 7.5)), error(503, "unavailable", 1), ...Array(9).fill(bare(429, "2")), admitted());
  await open().enter();
  eq(slept, [...Array(9).fill(7.5), 1, ...Array(9).fill(2)]);
  for (const between of [bare(429, "2"), waiting(1, "t1")]) {      // it counts those in a row only
    hold({});
    play(...Array(4).fill(lost), between, ...Array(4).fill(lost), admitted());
    await open().enter();
  }
  hold({ pass: "p0" });
  play(...Array.from({ length: 5 }, (_, i) => [error(403, "pass_invalid"), admitted("p" + (i + 1))]).flat().slice(0, 9));
  await assert.rejects(open().fetch(API), GaveUp);
  done();
});

test("only the documented answers drop a ticket or a pass", async () => {
  const drops = ["400 ticket_invalid", "410 ticket_expired", "403 pass_missing", "403 pass_expired", "403 pass_invalid"];
  const reasons = ["identity_missing", "ticket_invalid", "ticket_expired", "queue_full", "unavailable", "pass_missing", "pass_expired", "pass_invalid", "new", undefined];
  for (const kind of ["ticket", "pass"]) for (const status of [400, 401, 403, 404, 405, 410, 429, 500, 502, 503])
    for (const source of ["waiting-room", "other", undefined]) for (const reason of reasons) {
      hold({ [kind]: "kept" });
      play(answer(status, { source, reason }));
      // It ends at the first wait, so that there is one answer in each case.
      await open({ sleep: async () => { throw new Error("enough"); } }).fetch(API).catch(() => {});
      const dropped = source === "waiting-room" && drops.includes(status + " " + reason) && reason.startsWith(kind);
      eq(held(), dropped ? {} : { [kind]: "kept" }, [kind, status, source, reason].join(" "));
    }
});

test("two tabs: one goes on with what the other one got, and drops only what was refused", async () => {
  hold({ ticket: "t1" });
  // While this tab waits, the other one gets a newer ticket, then a pass.
  const changes = [{ ticket: "t2" }, { pass: "other" }];
  play(waiting(), waiting(), OK);
  await open({ sleep: async () => hold(changes.shift()) }).fetch(API);
  eq(seen, [["GET", "/queue", "t1", null], ["GET", "/queue", "t2", null], ["GET", "/api", null, "other"]]);
  // The refusal of an old ticket or pass comes when the other tab has a new one already.
  hold({ ticket: "old" });
  play(() => { hold({ ticket: "new" }); return error(410, "ticket_expired")(); }, admitted("p1"), () => { hold({ pass: "p2" }); return error(403, "pass_expired")(); }, OK);
  await open().fetch(API);
  eq(seen, [["GET", "/queue", "old", null], ["GET", "/queue", "new", null], ["GET", "/api", null, "p1"], ["GET", "/api", null, "p2"]]);
  // The other tab drops the pass just after this one has seen that there is one.
  hold({ pass: "p1" });
  const room = open(), read = storage.getItem;
  await room.enter();
  storage.getItem = function (k) { const text = read.call(this, k); storage.getItem = read; hold({}); return text; };
  play(admitted("p2"), OK);
  eq((await room.fetch(API)).status, 200);
});

test("calls at the same time share one place; one that is aborted does not end the wait of the others", async () => {
  const stop = new AbortController(), waits = [];
  play(waiting(1, "t1"), admitted(), OK, OK);
  const room = open({ sleep: () => new Promise((go) => waits.push(go)) });
  const calls = [room.fetch(API), room.fetch(API), room.fetch(API, { signal: stop.signal })];
  while (!waits.length) await new Promise(setImmediate);
  stop.abort();
  await assert.rejects(calls[2], { name: "AbortError" });
  waits[0]();
  eq((await Promise.all(calls.slice(0, 2))).map((r) => r.status), [200, 200]);
  eq(seen.map((x) => x[0] + x[1]), ["POST/queue", "GET/queue", "GET/api", "GET/api"]);
  done();
});

test("when nobody waits any more, it stops asking; the place is kept for the next call", async () => {
  const stop = new AbortController();
  let ended;
  play(waiting(1, "t1"));
  const room = open({ sleep: (_, signal) => new Promise((_, no) => { signal.addEventListener("abort", () => { ended = true; no(signal.reason); }); stop.abort(); }) });
  await assert.rejects(room.enter({ signal: stop.signal }), { name: "AbortError" });
  eq([ended, held()], [true, { ticket: "t1" }]);
  await assert.rejects(room.enter({ signal: stop.signal }), { name: "AbortError" });
  eq(seen.length, 1);
  for (const early of [true, false]) {                      // in the moment of the call, and in the middle of the first request
    const leave = new AbortController();
    play((request) => new Promise((_, no) => { request.signal.addEventListener("abort", () => no(request.signal.reason)); leave.abort(); }));
    const call = room.enter({ signal: leave.signal });
    if (early) leave.abort();
    await assert.rejects(call, { name: "AbortError" });
    await new Promise(setImmediate);
    eq([seen.length, events], [1, []]);
  }
  play(admitted());
  room.sleep = async () => {};
  await room.enter();
});

test("a logout in the middle ends the calls, and a late answer saves nothing", async () => {
  for (const [state, late] of [[{ ticket: "t1" }, admitted()], [{ ticket: "t1" }, waiting(1, "t2")], [{ ticket: "t1" }, error(410, "ticket_expired")],
    [{ pass: "p1" }, error(403, "pass_expired")], [{ pass: "p1" }, OK]]) {
    let room;
    hold(state);
    play(() => { room.signOut(); return late(); });
    room = open();
    await assert.rejects(room.fetch(API), { name: "AbortError" });
    await new Promise(setImmediate);                        // the caller is told at once, the late answer is read after that
    eq(held(), null);
    await assert.rejects(room.enter(), { name: "AbortError" });
    eq([seen.length, events], [1, []]);
  }
});

test("a logout ends a request to the API that is under way", async () => {
  hold({ pass: "p1" });
  let room;
  play((request) => new Promise((_, no) => { request.signal.addEventListener("abort", () => no(request.signal.reason)); room.signOut(); }));
  room = open();
  await assert.rejects(room.fetch(API), { name: "AbortError" });
});

test("the next login of the same user is not touched by the client of the last one", async () => {
  const last = open(), started = open();
  let next;
  play(waiting(1, "t1"), admitted("next"));
  started.sleep = async () => {                             // the last login ends while its client waits, and the next one begins
    started.signOut();
    next = open().enter();
    await next;
    started.signOut();
  };
  await assert.rejects(started.enter(), { name: "AbortError" });
  await next;
  eq(held(), { pass: "next" });
  last.signOut();                                           // a page that was not told signs out later: this is what it is for
  eq(held(), null);
});

test("a tab that was not told of the logout goes on, and what it saves is of its own user", async () => {
  hold({ ticket: "t1" });
  play(waiting(1), admitted("p1"), OK);
  const room = open({ sleep: async () => { open().signOut(); hold({ ticket: "b1" }, "bob"); } });
  eq((await room.fetch(API)).status, 200);
  eq([seen.map((x) => x[2] ?? x[3]), held(), held("bob")], [["t1", null, "p1"], { pass: "p1" }, { ticket: "b1" }]);
});

test("another tab has the lock and gets a newer ticket: the pass is used, and the ticket is there when it is refused", async () => {
  const lock = heldLock();
  await withLock(lock.request, async () => {
    hold({ ticket: "t1" });
    play(admitted("p1"), error(403, "pass_expired"), admitted("p2"), OK);
    const call = open().fetch(API);
    await lock.asked;
    hold({ ticket: "t2" });
    lock.free();
    eq((await call).status, 200);
    eq(seen.map((x) => [x[0], x[2], x[3]]), [["GET", "t1", null], ["GET", null, "p1"], ["GET", "t2", null], ["GET", null, "p2"]]);
    eq(held(), { pass: "p2" });
  });
});

test("all tabs change the storage one after the other", async () => {
  const set = storage.setItem, names = new Set();
  let inside = false;
  const request = async (name, step) => {
    names.add(name);
    await new Promise(setImmediate);
    inside = true;
    try { return step(); } finally { inside = false; }
  };
  storage.setItem = function (...args) { if (args[1] !== "{}" && !inside) stray.push("a change without the lock"); set.apply(this, args); };
  await withLock(request, async () => {
    play(waiting(1, "t1"), error(410, "ticket_expired"), admitted(), error(403, "pass_expired"), admitted("p2"), OK);
    eq((await open().fetch(API)).status, 200);
    eq([[...names], held()], [[place("alice")], { pass: "p2" }]);
  });
});

test("no two of queue and user share a place", async () => {
  const pairs = [["http://a/queue", "team:bob"], ["http://a/queue:team", "bob"], ["http://a/queue", "1"], ["http://a/queue", 1], ["http://a/queue", "bob"]];
  for (const [queueUrl, user] of pairs) {
    play(admitted(queueUrl + user), OK);
    await open({ queueUrl, user }).fetch(API);
    eq(seen.length, 2);                                     // a pass of another pair would save the first request
  }
});

test("a logout or an abort ends a call at once, whatever it waits for", async () => {
  const never = () => new Promise(() => {}), stuck = answer(403, {})();
  stuck.clone = () => ({ json: never });
  const free = globalThis.navigator?.locks?.request.bind(navigator.locks) ?? ((name, step) => step());
  const waits = {                                           // what it waits for: how to make it wait
    "the login of the app": () => ({ auth: never }),
    "the queue": () => { play(never); },
    "the time to ask again": () => { play(waiting(1, "t1")); return { sleep: never }; },
    "the API": () => { hold({ pass: "p1" }); play(never); },
    "the body of an error": () => { hold({ pass: "p1" }); play(() => stuck); },
    "the lock after a pass came": () => { play(admitted()); return { lock: never }; },
    "the lock after a pass was refused": () => { hold({ pass: "p1" }); play(error(403, "pass_expired")); return { lock: never }; },
  };
  for (const [what, make] of Object.entries(waits)) {
    for (const [how, end] of [["fetch", "logout"], ["fetch", "abort"], ["enter", "logout"], ["enter", "abort"]]) {
      storage = new Storage();
      play();
      const { lock = free, ...more } = make() ?? {}, stop = new AbortController(), room = open(more);
      if (how === "enter" && held()?.pass) continue;        // nothing to wait for
      await withLock(lock, async () => {
        const call = (how === "fetch" ? room.fetch(API, { signal: stop.signal }) : room.enter({ signal: stop.signal })).then(() => "an answer", (e) => e.name);
        await new Promise((go) => setTimeout(go, 5));
        if (end === "logout") room.signOut(); else stop.abort();
        const late = new Promise((go) => setTimeout(go, 50, "still waiting"));
        eq([what, how, end, await Promise.race([call, late])], [what, how, end, "AbortError"]);
      });
    }
  }
});

test("an abort still arrives after the garbage collector has run", async () => {
  const never = () => new Promise(() => {}), stops = (request) => new Promise((_, no) => request.signal.addEventListener("abort", () => no(request.signal.reason)));
  const calls = {
    "fetch": (room, signal) => room.fetch(API, { signal }), "fetch of a Request": (room, signal) => room.fetch(new Request(API, { signal })),
    "enter": (room, signal) => room.enter({ signal }), "enter, joined": (room, signal) => room.enter({ signal: AbortSignal.any([signal]) }),
  };
  for (const [how, call] of Object.entries(calls)) {
    for (const [wait, state, answers] of [["the queue", {}, [stops]], ["the time to ask again", {}, [waiting(1, "t1")]], ["the API", { pass: "p1" }, [stops]]]) {
      if (state.pass && how.startsWith("enter")) continue;      // nothing to wait for
      for (const end of ["abort", "logout"]) {
        storage = new Storage();
        hold(state);
        play(...answers);
        const stop = new AbortController(), room = open({ sleep: never });
        const over = call(room, stop.signal).then(() => "an answer", (e) => e.name);
        await collect();
        if (end === "abort") stop.abort(); else room.signOut();
        eq([how, wait, end, await Promise.race([over, new Promise((go) => setTimeout(go, 1000, "still waiting"))])], [how, wait, end, "AbortError"]);
      }
    }
  }
});

test("a logout by the app while it is asked for the login ends the call as well", async () => {
  for (const how of ["fetch", "enter"]) {
    for (const state of [{}, { pass: "p1" }]) {
      if (how === "enter" && state.pass) continue;
      hold(state);
      const room = open({ auth: () => { room.signOut(); return new Promise(() => {}); } });
      const call = room[how](API).then(() => "an answer", (e) => e.name);
      eq(await Promise.race([call, new Promise((go) => setTimeout(go, 50, "still waiting"))]), "AbortError");
    }
  }
});

test("a page that stays open for days keeps no listener of a call that is over", async () => {
  const listen = AbortSignal.prototype.addEventListener, own = Object.hasOwn(AbortSignal.prototype, "addEventListener"), left = [];
  AbortSignal.prototype.addEventListener = function (type, fn, options) {
    if (new Error().stack.split("\n")[2].includes("client.js")) left.push(options?.signal);
    return listen.call(this, type, fn, options);
  };
  try {
    play(waiting(0.001, "t1"), admitted(), OK);
    await open({ sleep: undefined }).fetch(API);
  } finally {
    if (own) AbortSignal.prototype.addEventListener = listen; else delete AbortSignal.prototype.addEventListener;
  }
  eq(left.map((signal) => signal?.aborted), [true, true, true]);      // the call, the wait for a pass, the time to ask again
});

test("a logout while the body of an error is read: no answer, and nothing is told", async () => {
  for (const [status, reason, source] of [[403, "pass_expired"], [503, "guard_busy", "backend-guard"], [403, "of the backend", "app"]]) {
    hold({ pass: "p1" });
    const room = open(), late = error(status, reason, 1, source)(), clone = late.clone.bind(late);
    late.clone = () => ({ json: async () => { room.signOut(); return clone().json(); } });
    play(() => late);
    await assert.rejects(room.fetch(API), { name: "AbortError" });
    await new Promise((go) => setTimeout(go, 5));
    eq([events, held()], [[], null]);
  }
});

test("another tab has the lock: a call that ended meanwhile saves nothing and tells nothing", async () => {
  for (const [state, late] of [[{}, admitted("old")], [{ ticket: "t1" }, admitted("old")], [{}, waiting(1, "old")], [{ ticket: "t1" }, error(410, "ticket_expired")],
    [{ pass: "p1" }, error(403, "pass_expired")]]) {
    for (const end of ["logout", "abort"]) {
      const lock = heldLock(), stop = new AbortController();
      await withLock(lock.request, async () => {
        hold(state);
        play(late);
        const room = open(), call = assert.rejects(room.fetch(API, { signal: stop.signal }), { name: "AbortError" });
        await lock.asked;
        if (end === "logout") room.signOut(); else stop.abort();
        await call;
        const after = state.pass || state.ticket ? state : { pass: "newer" };      // of the next login, or of another tab
        hold(after);
        lock.free();
        await new Promise((go) => setTimeout(go, 5));
        eq([end, held(), events], [end, after, []]);
      });
    }
  }
});

test("another tab has the lock and gets a pass as well: the newer one stays", async () => {
  const lock = heldLock();
  await withLock(lock.request, async () => {
    play(admitted("old"), OK);
    const call = open().fetch(API);
    await lock.asked;
    hold({ pass: "newer" });
    lock.free();
    eq((await call).status, 200);
    eq([seen.at(-1)[3], held()], ["newer", { pass: "newer" }]);
  });
});

test("three tabs in any order: no ticket and no pass is lost before the server has ended it", async () => {
  for (let seed = 1; seed <= Number(process.env.SEEDS ?? 40); seed++) {
    let state = seed, count = 0, line = Promise.resolve();
    const random = () => (state = (state * 48271) % 2147483647) / 2147483647;
    const wait = async () => { for (let i = Math.floor(random() * 6); i > 0; i--) await new Promise(setImmediate); };
    const over = new Set(), stored = new Set(), wrong = [], set = Storage.prototype.setItem;
    storage = new Storage();
    storage.setItem = function (key, text) {
      const all = ({ tickets = [], pass } = {}) => [...tickets, ...(pass ? [pass] : [])], now = all(JSON.parse(text));
      for (const x of all(JSON.parse(this.getItem(key)) ?? {})) if (!now.includes(x) && !over.has(x)) wrong.push(`${x} was lost: ${text}`);
      now.forEach((x) => stored.add(x));
      set.call(this, key, text);
    };
    const server = async (request) => {
      const ticket = request.headers.get("X-Waiting-Room-Ticket"), pass = request.headers.get("X-Waiting-Room-Pass"), luck = random();
      await wait();
      let reply;
      if (pass) {
        if (luck < 0.4) over.add(pass);
        reply = over.has(pass) ? error(403, "pass_expired") : OK;
      } else if (ticket && (luck < 0.25 || over.has(ticket))) {
        over.add(ticket);
        reply = error(410, "ticket_expired");
      } else if (luck < 0.5) {
        if (ticket) over.add(ticket);
        reply = admitted("p" + ++count);
      } else {
        const next = !ticket || luck < 0.75 ? "t" + ++count : undefined;
        if (ticket && next) over.add(ticket);
        reply = waiting(1, next);
      }
      await wait();
      const answer = reply(), body = await answer.clone().json();
      if (body.ticket) answer.given = body.ticket;
      return answer;
    };
    const lock = (name, step) => (line = line.then(wait).then(step));
    await withLock(lock, () => Promise.all([1, 2, 3].map(async () => {
      let given;
      const room = open({ sleep: wait, fetch: async (request) => { const a = await server(request); given = a.given; return a; },
        onEvent: ({ type }) => { if (type === "waiting" && given && !stored.has(given)) wrong.push(given + " was never saved"); } });
      for (let i = 0; i < 3; i++) await room.fetch(API).catch((e) => { if (!(e instanceof GaveUp)) throw e; });
    })));
    eq([seed, wrong], [seed, []]);
  }
});

test("two tabs: a late answer takes nothing away from the other tab", async () => {
  play(() => { hold({ pass: "p1" }); return waiting(1, "t1")(); }, OK);
  await open().fetch(API);
  eq(held(), { pass: "p1", ticket: "t1" });                 // its place, if the pass is refused
  hold({ ticket: "t1" });                                   // both came late with t1: a renewed ticket is asked before a new number
  play(() => { hold({ ticket: "t2" }); return waiting(1, "t3")(); }, error(410, "ticket_expired"), admitted());
  await open().enter();
  eq([seen.map((x) => x[2]), held()], [["t1", "t3", "t2"], { pass: "p1" }]);
});

test("two tabs: a new number and a late appointment are both kept, whichever comes first", async () => {
  hold({ ticket: "t1" });
  play(error(410, "ticket_expired"), () => { hold({ ticket: "t1-late" }); return waiting(1, "t2")(); }, error(410, "ticket_expired"), admitted());
  await open().enter();
  eq([seen.map((x) => [x[0], x[2]]), held()], [[["GET", "t1"], ["POST", null], ["GET", "t1-late"], ["GET", "t2"]], { pass: "p1" }]);
});

test("a new signing key: all old tickets are dropped one after the other, and only a fresh one that is refused ends it", async () => {
  hold({ ticket: ["t1", "t2"] });
  play(error(400, "ticket_invalid"), error(400, "ticket_invalid"), waiting(1, "t3"), admitted());
  await open().enter();
  eq([seen.map((x) => x[2]), held()], [["t1", "t2", null, "t3"], { pass: "p1" }]);
});

test("a queue that never answers is asked again after 30 s", async () => {
  const real = AbortSignal.timeout, limits = [];
  AbortSignal.timeout = (ms) => { limits.push(ms); return real.call(AbortSignal, 20); };
  const alive = setTimeout(() => {}, 5000);                 // the timer of a signal does not keep Node running
  try {
    hold({ ticket: "t1" });
    const silent = (request) => new Promise((_, no) => collect() && request.signal.addEventListener("abort", () => no(request.signal.reason)));
    const stands = (request) => new Response(new ReadableStream({ start(c) { request.signal.addEventListener("abort", () => c.error(request.signal.reason)); } }));
    play(silent, stands, admitted());
    await open().enter();
    eq([seen.map((x) => x[2]), limits], [["t1", "t1", "t1"], [30000, 30000, 30000]]);
  } finally {
    AbortSignal.timeout = real;
    clearTimeout(alive);
  }
});

test("a storage that is full: it goes on without it, and a logout ends that too", async () => {
  hold({ ticket: "t1" });
  storage.setItem = () => { throw new Error("full"); };
  play(waiting(1, "t2"), admitted(), OK);
  const room = open();
  await room.fetch(API);
  eq(seen.map((x) => x[2] ?? x[3]), ["t1", "t2", "p1"]);
  room.signOut();
  eq(held(), null);
  await assert.rejects(room.enter(), { name: "AbortError" });
});

test("a storage that is full only once: the page goes on alone and leaves alone what other tabs write", async () => {
  hold({ ticket: "t1" });
  const set = storage.setItem;
  storage.setItem = () => { storage.setItem = set; throw new Error("full"); };
  play(admitted("p1"), () => { hold({ pass: "p2" }); return error(403, "pass_expired")(); }, admitted("p3"), OK);
  const room = open();
  await room.fetch(API);
  eq([seen.at(-1)[3], held()], ["p3", { pass: "p2" }]);
});

test("a damaged or a forbidden storage does not stop it", async () => {
  for (const text of ["{oops", "null", "7", '"x"']) {
    storage.setItem(place("alice"), text);
    play(admitted());
    await open().enter();
    eq(held(), { pass: "p1" });
  }
  const no = () => { throw new Error("denied"); }, before = Object.getOwnPropertyDescriptor(globalThis, "localStorage");
  Object.defineProperty(globalThis, "localStorage", { get: no, configurable: true });
  try {
    for (const given of [{ storage: { getItem: no, setItem: no, removeItem: no } }, { storage: undefined }]) {
      open(given).signOut();
      play(waiting(1, "t1"), admitted(), OK);
      const room = open(given);
      eq((await room.fetch(API)).status, 200);
      eq(seen.map((x) => x[2] ?? x[3]), [null, "t1", "p1"]);
    }
  } finally {
    delete globalThis.localStorage;
    if (before) Object.defineProperty(globalThis, "localStorage", before);
  }
});

test("the real wait: it ends in time, at an abort, and at once when a page that slept is seen again", async () => {
  const listeners = new Set(), wait = async (seconds, signal = new AbortController().signal) => {
    const from = performance.now();
    play(waiting(seconds, "t1"), admitted());
    hold({});
    await open({ sleep: undefined }).enter({ signal });
    return performance.now() - from;
  };
  const time = await wait(0.2);
  assert.ok(time >= 195 && time < 400, String(time));
  const stop = new AbortController();
  setTimeout(() => stop.abort(), 50);
  await assert.rejects(wait(30, stop.signal), { name: "AbortError" });
  globalThis.document = { visibilityState: "visible", addEventListener: (_, f, { signal }) => { listeners.add(f); signal.addEventListener("abort", () => listeners.delete(f)); } };
  const now = Date.now;
  try {
    setTimeout(() => { for (const f of listeners) f(); }, 30);          // seen again, but not yet time
    setTimeout(() => { Date.now = () => now() + 60000; for (const f of listeners) f(); }, 100);
    const slept = await wait(30);
    assert.ok(slept >= 95 && slept < 400, String(slept));
    eq(listeners.size, 0);
  } finally {
    Date.now = now;
    delete globalThis.document;
  }
});
