"""T26: the browser client tools/fake-server/client.js and its page, in a real Chrome against a real Kong of another origin.

usage: [KONG_IMAGE=kong:3.9.5] [CHROME=<program>] browser.py [case ...]
"""
import http.server
import json
import os
import pathlib
import shutil
import subprocess
import tempfile
import threading

from rig import ROOT, Rig, eq, main, until

CHROME = os.environ.get("CHROME") or shutil.which("google-chrome") or "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
TOOLS = """
import { WaitingRoom } from "./client.js";
const given = GIVEN, pause = (ms) => new Promise((go) => setTimeout(go, ms));
const until = async (what, fn) => { for (let i = 0; !fn(); i++) { if (i > 600) throw new Error("not in 60 s: " + what); await pause(100); } };
const room = (more) => new WaitingRoom({ queueUrl: given.base + "/queue", user: "alice", auth: () => ({ Authorization: given.login }), ...more });
const saved = () => JSON.parse(localStorage.getItem("waiting-room:" + JSON.stringify([given.base + "/queue", "alice"])));
async function run() { BODY }
run().catch((e) => ({ error: String(e.stack ?? e) })).then((result) => fetch("/result", { method: "POST", body: JSON.stringify(result) }));
"""


class Browser:
    """Serves the client from an origin of its own, and gives back what a script in a page of that origin returns."""

    def __init__(self):
        case = self

        class Server(http.server.SimpleHTTPRequestHandler):
            def __init__(self, *a):
                super().__init__(*a, directory=str(ROOT / "tools/fake-server"))

            def do_GET(self):
                if self.path != "/run":
                    return super().do_GET()
                self.answer(b'<!doctype html><title>run</title><body><script type="module">' + case.script.encode() + b"</script>")

            def do_POST(self):
                case.result = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                self.answer(b"")

            def answer(self, body):
                self.send_response(200)
                self.send_header("Content-Type", "text/html")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, *_):
                pass
        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Server)
        self.origin = "http://127.0.0.1:%d" % self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def run(self, body, given, timeout=90, flags=()):
        self.script, self.result = TOOLS.replace("GIVEN", json.dumps(given)).replace("BODY", body), None
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as home:
            chrome = subprocess.Popen([CHROME, "--headless=new", "--user-data-dir=" + home, "--no-first-run", "--disable-background-networking",
                                       "--disable-popup-blocking", *flags, self.origin + "/run"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            try:
                until("the page is done", lambda: self.result is not None, timeout, 0.2)
            finally:
                chrome.terminate()
                chrome.wait(20)
        assert "error" not in self.result, self.result["error"]
        return self.result

    def kong(self, rig, **queue):
        """A Kong that lets the pages of this origin in, with its queue open. Gives what the script has to know."""
        cors = {"name": "cors", "config": {"origins": [self.origin], "methods": ["GET", "POST"], "exposed_headers": ["Retry-After"],
                                           "headers": ["Authorization", "Content-Type", "X-Waiting-Room-Ticket", "X-Waiting-Room-Pass"]}}
        rig.kong("k1", rig.config(rig.redis(), queue=queue, everywhere=[cors]))
        until("the queue is open", lambda: rig.ask("k1", "POST", "/queue", {"Authorization": rig.bearer("first")}).status == 200, 10, 0.3)
        return {"base": "http://127.0.0.1:%d" % rig.ports["k1", 8000], "login": rig.bearer("alice")}


def flow():
    """Two tabs with the page of the example wait behind others, share one place and one pass, and get over a refused pass."""
    browser = Browser()
    with Rig() as rig:
        given = browser.kong(rig)
        given["crowd"] = [rig.bearer("other%d" % i) for i in range(60)]
        got = browser.run("""
            const tab = () => new Promise((go) => {
              const frame = Object.assign(document.createElement("iframe"), { src: "page.html", onload: () => go(frame.contentDocument) });
              document.body.append(frame);
            });
            const press = (page) => {
              const form = page.forms.start;
              Object.entries({ base: given.base, user: "alice", token: given.login.split(" ")[1], path: "/api" }).forEach(([k, v]) => { form.elements[k].value = v; });
              form.querySelector("button").click();
            };
            const text = (page, id) => page.getElementById(id).textContent, tabs = [await tab(), await tab()], result = {};
            // The crowd comes now and not before: a slow machine may need longer to open the pages than the crowd needs to get in.
            const crowd = await Promise.all(given.crowd.map((Authorization) => fetch(given.base + "/queue", { method: "POST", headers: { Authorization } })));
            result.crowd = crowd.filter((r) => r.status === 200).length;
            tabs.forEach(press);
            // Both take a number at the same moment, so one of them is told to ask again after 1 s.
            await until("both wait", () => tabs.every((t) => text(t, "place").includes("number")));
            result.places = tabs.map((t) => text(t, "place"));
            await until("both are through", () => tabs.every((t) => text(t, "answer")));
            result.answers = tabs.map((t) => text(t, "answer").split("\\n")[0]);
            result.hidden = tabs.map((t) => t.getElementById("wait").hidden);
            const first = saved();
            localStorage.setItem("waiting-room:" + JSON.stringify([given.base + "/queue", "alice"]), JSON.stringify({ ...first, pass: "rubbish" }));
            tabs[0].getElementById("answer").textContent = "";
            press(tabs[0]);
            await until("through again", () => text(tabs[0], "answer"));
            result.other = saved().pass !== "rubbish";
            const own = room();
            await own.enter();
            own.signOut();
            result.out = await own.enter().then(() => "still in", (e) => e.name);
            return { ...result, again: text(tabs[0], "answer").split("\\n")[0], kept: first.tickets, left: saved() };
        """, given)
        places = [int(p.split("number ")[1].split()[0]) for p in got.pop("places")]
        eq(min(places) > 20 and abs(places[0] - places[1]) <= 15, True, "one place in the line for both tabs: %s" % places)
        eq(got, {"crowd": 60, "answers": ["HTTP 200"] * 2, "hidden": [True] * 2, "again": "HTTP 200", "kept": [], "other": True, "out": "AbortError", "left": None}, "the pages")


def hidden():
    """A tab that nobody sees still asks in time. Chrome lets the timers of such a tab run once a minute, but only timers that were
    started by a timer; the client starts each of its waits when an answer comes. Chrome does so after 5 minutes, here after 5 s."""
    browser = Browser()
    with Rig() as rig:
        given = browser.kong(rig, admit_rate=0)
        got = browser.run("""
            open("about:blank");
            await until("nobody sees this tab", () => document.visibilityState === "hidden");
            const chained = [], late = [], stop = new AbortController();
            let last = performance.now();
            (function tick() { setTimeout(() => { chained.push(performance.now() - last); last = performance.now(); tick(); }, 1000); })();
            let due;
            const from = last, own = room({ fetch: async (request) => {
              if (performance.now() - from > 75000) stop.abort();
              if (due) late.push((performance.now() - due) / 1000);
              const response = await fetch(request);
              due = performance.now() + (await response.clone().json()).retry.after_seconds * 1000;
              return response;
            } });
            await own.enter({ signal: stop.signal }).catch((e) => { if (!stop.signal.aborted) throw e; });
            return { chained: Math.max(...chained, performance.now() - last) / 1000, late, seen: document.visibilityState };
        """, given, timeout=130, flags=["--enable-features=IntensiveWakeUpThrottling:grace_period_seconds/5"])
        eq((got["seen"], got["chained"] > 30), ("hidden", True), "Chrome held the timers of the tab back: %s" % got)
        eq(len(got["late"]) >= 8 and max(got["late"]) < 2, True, "how late the client asked, in seconds: %s" % got["late"])
        return "a chained timer stood for %.0f s, the client asked %d times and at most %.1f s late" % (got["chained"], len(got["late"]), max(got["late"]))


CASES = {f.__name__: f for f in (flow, hidden)}

if __name__ == "__main__":
    main(CASES)
