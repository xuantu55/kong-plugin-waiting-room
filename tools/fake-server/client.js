/**
 * A sample client for the browser. It follows the client contract in the README of the plugin, and needs no other code.
 *
 *   const room = new WaitingRoom({
 *     queueUrl: "https://api.example.com/queue",
 *     user: "42",          // who is signed in: the same text each time for the same user. It is saved, so never the login token.
 *     auth: () => ({ Authorization: `Bearer ${token()}` }),    // asked before each request, so a renewed token is used
 *     onEvent: (event) => show(event),
 *   });
 *   const response = await room.fetch("https://api.example.com/orders", { method: "POST", body });
 *
 * `fetch` goes through the queue when it has to. Make one WaitingRoom for each login, and call `signOut` at its end.
 * All tabs of the site share the ticket and the pass of the user. `signOut` deletes both and ends the client of its own tab; the
 * app tells its other tabs, as it does about the login itself. One that is not told goes on, and can save a ticket or a pass
 * again. Nobody else can use them: the server knows whose they are.
 * Serve the page over https (or from localhost): only there can the tabs take turns when they change the two.
 */
const TICKET = "X-Waiting-Room-Ticket", PASS = "X-Waiting-Room-Pass";
const MAX_SILENCE = 30;     // seconds for one answer of the queue; a mobile network can stand without an error
const MAX_STRANGE = 5;      // the same dead end this many times in a row is reported instead of repeated

/** The login is missing or over. Ticket and pass are kept: call again after the sign-in of the same user. */
export class LoginRequired extends Error { name = "LoginRequired"; }
/** Asking again does not help now. Ticket and pass are kept, so a later call goes on from there. */
export class GaveUp extends Error { name = "GaveUp"; }

export class WaitingRoom {
  #leaving = new AbortController();
  #loop = null;
  #alone = null;            // what this page knows, when the storage does not take it
  #calls = new Set();       // an abort goes through the Requests of a call. A browser keeps them for it, Node may not

  /** For a login by cookie on another origin, give `fetch: (request) => fetch(request, { credentials: "include" })`. */
  constructor({ queueUrl, user, auth = () => ({}), onEvent = () => {}, storage = shared(),
                fetch = (request) => globalThis.fetch(request), sleep = pause, random = Math.random }) {
    if (!user) throw new TypeError("user is missing: whose ticket and pass are they?");
    Object.assign(this, { auth, onEvent, storage, send: fetch, sleep, random, queueUrl,
                          key: "waiting-room:" + JSON.stringify([queueUrl, user]) });
  }

  /** Call a protected API. A network error is the caller's to handle: the request may have reached the backend. */
  async fetch(input, init) {
    const given = new Request(input, init), request = new Request(given, { signal: AbortSignal.any([given.signal, this.#leaving.signal]) });
    const call = [input, given, request];
    this.#calls.add(call);
    try {
      return await before(request.signal, this.#fetch(request));
    } finally {
      this.#calls.delete(call);
    }
  }

  async #fetch(request) {
    for (let refused = 0; ;) {
      await this.enter({ signal: request.signal });
      const { pass } = this.#saved();
      if (!pass) continue;                                      // another tab has just dropped it
      const response = await this.#call(request.clone(), { [PASS]: pass });
      const told = [401, 403, 429, 503].includes(response.status) ? await read(response) : null;
      request.signal.throwIfAborted();                          // nobody waits for it any more
      if (!told) return response;
      if (response.status === 401) throw new LoginRequired();
      if (response.status === 429 || (response.status === 503 && told.source === "backend-guard")) {
        this.onEvent({ type: told.reason ?? "rate_limited" });  // rules 7 and 8: the same request with the same pass
      } else if (told.says("403 pass_missing", "403 pass_expired", "403 pass_invalid")) {
        await this.#change((now) => now.pass === pass ? { ...now, pass: undefined } : undefined, request.signal);
        this.onEvent({ type: told.reason });
        if (++refused >= MAX_STRANGE) throw new GaveUp(`every new pass is refused: ${told.reason}`);
      } else {
        return response;
      }
      await this.sleep(this.#delay(told), request.signal);
    }
  }

  /** Wait until a pass is in hand. Calls at the same time share one place and one series of questions. */
  async enter({ signal } = {}) {
    const end = AbortSignal.any([this.#leaving.signal, ...(signal ? [signal] : [])]);
    end.throwIfAborted();
    if (this.#saved().pass) return;
    const loop = this.#loop ??= this.#start();
    loop.guests += 1;
    try {
      await before(end, loop.done);
    } finally {
      loop.guests -= 1;
      if (loop.guests === 0) this.#end(loop);                   // nobody waits any more
    }
  }

  /** Rule 11: on logout. Ticket and pass are gone when it returns, and all calls under way in this tab end with an AbortError. */
  signOut() {
    if (this.#leaving.signal.aborted) return;                   // the next login may have begun
    this.#leaving.abort();
    try { this.storage.removeItem(this.key); } catch { /* forbidden */ }
  }

  #start() {
    const stop = new AbortController(), loop = { guests: 0, stop, signal: AbortSignal.any([stop.signal, this.#leaving.signal]) };
    loop.done = this.#ask(loop).finally(() => this.#end(loop));
    loop.done.catch(() => {});                                  // those who wait get the error; there may be none left
    return loop;
  }

  #end(loop) {
    if (this.#loop === loop) this.#loop = null;
    loop.stop.abort();
  }

  async #ask(loop) {                                            // it holds what an abort goes through, as #calls does
    const { signal } = loop;
    for (let strange = 0, invalid = 0, again = false; !this.#saved().pass;) {
      const [ticket] = this.#saved().tickets;
      let told;
      try {
        const limit = AbortSignal.timeout(MAX_SILENCE * 1000), request = new Request(this.queueUrl,
          { method: ticket ? "GET" : "POST", cache: "no-store", signal: AbortSignal.any([signal, limit]) });
        loop.held = [limit, request];
        told = await read(await this.#call(request, ticket ? { [TICKET]: ticket } : {}));
      } catch {
        told = await read(null);                                // no connection, or an answer that a browser may not read
      }
      signal.throwIfAborted();                                  // nobody waits for it any more
      if (told.source === "waiting-room" && told.status === 200) {
        strange = 0;
        const { body } = told;
        if (body.pass) {                                        // rule 1: it ends the ticket it is for, not another one
          await this.#change((now) => now.pass ? undefined : { tickets: without(now, ticket), pass: body.pass }, signal);
          this.onEvent({ type: "admitted", pass_expires_in: body.pass_expires_in });
          return;
        }
        if (body.ticket) {                                      // rule 1: a renewed ticket is the next to ask with, a new number the last
          again ||= invalid > 0;
          await this.#change((now) => ({ ...now, tickets: ticket ? [body.ticket, ...without(now, ticket)] : [...now.tickets, body.ticket] }), signal);
        }
        this.onEvent({ type: "waiting", position: body.position, eta_seconds: body.eta_seconds });
      } else if (told.status === 401) {                         // of the queue or of the login plugin in front of it
        throw new LoginRequired();
      } else if (told.says("400 ticket_invalid", "410 ticket_expired")) {
        // One more number and no second one; and an end also for a tab that only finds what the others took.
        if (told.reason === "ticket_invalid" && (++invalid >= MAX_STRANGE || again)) throw new GaveUp("new tickets are refused as well");
        await this.#change((now) => ({ ...now, tickets: without(now, ticket) }), signal);
        this.onEvent({ type: told.reason });
      } else if (told.status === 429 || told.says("503 queue_full", "503 unavailable")) {
        strange = 0;
        this.onEvent({ type: told.reason ?? "rate_limited" });
      } else {                                                  // rule 8: anything unknown keeps the ticket
        this.onEvent({ type: "strange_error", status: told.status });
        if (++strange >= MAX_STRANGE) throw new GaveUp(`the queue keeps answering with HTTP ${told.status}`);
      }
      await this.sleep(this.#delay(told), signal);
    }
  }

  async #call(request, headers) {
    for (const [name, value] of Object.entries({ ...await this.auth(), ...headers })) request.headers.set(name, value);
    return this.send(request);
  }

  /** Rule 2: the exact delay. Rule 8, for an answer without `source`: the header, else 5-7 seconds. */
  #delay({ source, body, header }) {
    const exact = source ? body.retry?.after_seconds : undefined;
    if (typeof exact === "number") return exact;
    return /^\d+$/.test(header) ? Number(header) : 5 + 2 * this.random();
  }

  /**
   * The pass of the user, and the tickets: nearly always one. Tabs that ask at the same moment can get two, and only the server
   * knows which of them is still good, so each stays until the server has ended it. Read again each time: other tabs change them.
   */
  #saved() {
    if (this.#alone) return this.#alone;
    let saved;
    try { saved = JSON.parse(this.storage.getItem(this.key)); } catch { /* forbidden, or damaged */ }
    return { tickets: Array.isArray(saved?.tickets) ? saved.tickets : [], pass: saved?.pass };
  }

  /**
   * Read, decide and write with no other tab in between. A page without https has no such lock and goes on without it.
   * `edit` gets what is there now, because another tab may have been faster: it takes nothing away but the ticket or the pass
   * that it asked with. Nothing changes for a call that is over.
   */
  async #change(edit, signal) {
    const step = async () => {                                  // `async`: Node 25 keeps the lock for ever when it throws at once
      signal.throwIfAborted();
      const next = edit(this.#saved());
      if (!next) return;
      try {
        if (!this.#alone) return this.storage.setItem(this.key, JSON.stringify(next));
      } catch { /* full or forbidden: from now on this page keeps its own and writes nothing there */ }
      this.#alone = next;
    };
    const locks = globalThis.navigator?.locks;
    await (locks ? locks.request(this.key, step) : step());
  }
}

const without = ({ tickets }, ticket) => tickets.filter((one) => one !== ticket);

/** The storage of the site. With cookies blocked even the look at it throws. */
function shared() {
  try { return globalThis.localStorage; } catch { return undefined; }
}

/** The result, or an error at once when the signal comes first: the promise may wait for a lock, a body, or the login of the app. */
async function before(signal, promise) {
  const over = new AbortController();
  try {
    return await Promise.race([promise, new Promise((_, reject) => {
      const end = () => reject(signal.reason);
      if (signal.aborted) end(); else signal.addEventListener("abort", end, { signal: over.signal });
    })]);
  } finally {
    over.abort();
  }
}

/** What an answer says. Without `source` it is not from this plugin or its guard, and its body is not believed. */
async function read(response) {
  let body;
  try { body = await response.clone().json(); } catch { /* no answer, or not JSON */ }
  const status = response?.status ?? 0, source = body?.source, reason = source ? body.reason : undefined;
  return { status, source, reason, body, header: response?.headers.get("Retry-After"),
           says: (...known) => source === "waiting-room" && known.includes(`${status} ${reason}`) };
}

/** A device that slept can fire its timers late. When the page is seen again and the time is over, go on at once. */
function pause(seconds, signal) {
  return new Promise((resolve, reject) => {
    signal.throwIfAborted();
    const due = Date.now() + seconds * 1000, over = new AbortController(), page = globalThis.document;
    const end = (how, value) => { clearTimeout(timer); over.abort(); how(value); };
    const timer = setTimeout(() => end(resolve), seconds * 1000);
    signal.addEventListener("abort", () => end(reject, signal.reason), { signal: over.signal });
    page?.addEventListener("visibilitychange", () => {
      if (page.visibilityState === "visible" && Date.now() >= due) end(resolve);
    }, { signal: over.signal });
  });
}
