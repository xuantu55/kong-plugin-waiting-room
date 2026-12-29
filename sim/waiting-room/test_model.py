"""The checks must pass on the design and fail on the deliberately broken variants."""
import math
import random
import unittest

from model import Params, Redis, Sim, User, duplicates, extremes, inversion, slot, stall, stranded, windows


def full_queue(p, seed=1, until=80, people=6000):
    s = Sim(p, seed)
    s.burst(people, 3, 2)
    return s.run(until)


def outage(p, seed=1, mode="lag", skew=0.0):
    s = Sim(p, seed)
    s.snapshots = True
    s.burst(4000, 3, 2)
    s.arrivals(300, 5, 60)
    s.at(20, lambda: setattr(s.redis, "up", False))

    def back():
        if mode == "lag":
            s.redis.fail_over(20, 1.0, skew)
        elif mode == "wipe":
            s.redis.wipe()
        s.redis.up = True
    s.at(30, back)
    return s.run(90)


class Measures(unittest.TestCase):
    def test_windows(self):
        self.assertEqual(windows([0, 1, 2, 12], 0, 12, 10, 1), [3, 2, 1])

    def test_extremes_are_exact(self):
        self.assertEqual(windows([0.09, 10.01], 0, 10.1), [1, 1])          # sampling misses the pair
        self.assertEqual(extremes([0.09, 10.01], 0, 10.1), (1, 2))
        self.assertEqual(extremes([1, 2, 13], 0, 14), (0, 2))              # nothing in (2, 13)

    def test_inversion(self):
        class U:
            def __init__(self, a, n): self.arrived, self.first_n = a, n
        self.assertEqual(inversion([U(0, 1), U(1, 2)]), (0.0, 0))
        self.assertEqual(inversion([U(0, 3), U(1, 1), U(2, 2)]), (2, 2))

    def test_stall(self):
        tr = [(0, 1, 9), (1, 1, 9), (2, 1, 9), (3, 2, 9), (4, 9, 9), (9, 9, 9)]
        self.assertEqual(stall(tr, 0, 9), 2)


class Design(unittest.TestCase):
    def test_full_queue_keeps_rate(self):
        s = full_queue(Params())
        low, high = extremes(s.admissions, 10, 80)
        self.assertGreaterEqual(low, 475)
        self.assertLessEqual(high, 525)

    def test_one_node_keeps_rate(self):
        low, high = extremes(full_queue(Params(nodes=1)).admissions, 10, 80)
        self.assertGreaterEqual(low, 475)
        self.assertLessEqual(high, 525)

    def test_rate_change_stays_between_old_and_new(self):
        s = Sim(Params(), 1)
        s.burst(9000, 3, 2)
        for i, n in enumerate(s.nodes):
            s.at(40 + i, lambda n=n: setattr(n, "rate", 0))
        s.run(120)
        self.assertLessEqual(extremes(s.admissions, 30, 70)[1], 525)
        self.assertEqual(extremes(s.admissions, 80, 120), (0, 0))

    def test_paused_queue_answers(self):
        s = Sim(Params(rate=0), 1)
        s.burst(3, 10, 1)
        s.run(60)
        self.assertEqual(len(s.admissions), 0)
        self.assertGreater(len(s.polls), 10)

    def test_every_node_advancing_is_caught(self):
        s = full_queue(Params(bug_node_advance=True, late_after=0), until=45, people=30000)
        self.assertGreater(max(windows(s.admissions, 15, 45)), 3000)

    def test_numbers_are_unique_and_dense(self):
        s = full_queue(Params())
        self.assertEqual(duplicates(s), 0)
        self.assertEqual(sorted(n for _, n in s.issued), list(range(1, len(s.issued) + 1)))

    def test_idle_hour_gives_no_burst(self):
        def go(**k):
            s = Sim(Params(**k), 1)
            s.burst(2000, 600, 1)
            s.run(640)
            return max(windows(s.admissions, 598, 640))
        self.assertLess(go(), 50 * 10 + 25 + 30)
        self.assertGreater(go(bug_no_tail_cap=True), 1500)

    def test_failover_no_duplicates_no_step_back(self):
        for mode in ("lag", "wipe"):
            s = outage(Params(), mode=mode)
            self.assertEqual(duplicates(s), 0, mode)
            self.assertEqual(sum(n.back for n in s.all_nodes), 0, mode)
            self.assertLessEqual(extremes(s.admissions, 20, 90)[1], 525, mode)

    def test_failover_without_reports_is_caught(self):
        self.assertGreater(duplicates(outage(Params(bug_no_max=True), mode="lag")), 0)
        s = outage(Params(bug_no_max=True), mode="wipe")
        self.assertGreater(sum(n.back for n in s.all_nodes), 0)

    def test_catch_up_burst_is_caught(self):
        s = outage(Params(bug_catch_up=True, recover=0), mode="none")
        self.assertGreater(max(windows(s.admissions, 28, 60)), 800)

    def test_outage_without_loss_is_not_caught_up(self):
        s = outage(Params(), mode="none")
        self.assertLessEqual(extremes(s.admissions, 20, 90)[1], 525)
        self.assertEqual(sum(u.not_before is not None for u in s.users), 0)

    def test_late_lane_spreads_the_return(self):
        def go(**k):
            s = Sim(Params(claim_window=60, **k), 1)
            s.burst(6000, 3, 1)
            s.at(10, lambda: [setattr(u, "away", (10, 70 + s.rng.random())) for u in s.users
                              if not u.admitted and s.rng.random() < 0.4])
            s.run(200)
            return max(windows(s.admissions, 60, 200)), s
        plain, _ = go(late_after=0)
        spread, s = go()
        self.assertGreater(plain, 1400)
        self.assertLess(spread, 1000)
        self.assertTrue(all(u.admitted - u.not_before < 1 for u in s.users if u.admitted and u.not_before))

    def test_obedient_clients_are_never_late(self):
        def go(late):
            s = Sim(Params(late_after=late, comp="control", comp_max=2), 1)
            s.burst(1000, 3, 2, fake=True)
            s.burst(2000, 6, 2)
            s.run(100)
            return sum(u.not_before is not None for u in s.users)
        self.assertEqual(go(10), 0)
        self.assertGreater(go(2), 0)

    def test_clock_jump_after_failover(self):
        for skew in (-20, 20):
            s = outage(Params(), skew=skew)
            self.assertLessEqual(extremes(s.admissions, 20, 90)[1], 525)
            self.assertGreaterEqual(extremes(s.admissions, 42, 90)[0], 475)

    def test_first_guest_after_idle_is_let_in(self):
        def go(**k):
            s = Sim(Params(**k), 1)
            s.burst(1, 300, 1)
            s.run(310)
            return s.users[0]
        self.assertTrue(go().direct)
        self.assertGreater(go(bug_expire_unissued=True).requeued, 0)

    def test_expired_turn_goes_to_the_back(self):
        s = Sim(Params(claim_window=10), 1)
        s.burst(3000, 3, 1)
        made = []

        def one():
            u = User(s)
            u.away = (s.now + 0.2, 90)
            made.append(u)
        s.at(3.5, one)
        s.run(120)
        self.assertEqual(made[0].requeued, 1)
        self.assertGreater(made[0].n, 3000)

    def test_slots_cannot_be_moved(self):
        """The slot depends on the number and the period only, so choosing when to ask gains nothing."""
        for n in range(200):
            first = slot(n, 1000.0, 120)
            self.assertEqual(slot(n, first - 0.001, 120), slot(n, first, 120))
            self.assertLess(first - 1000, 240)

    def test_late_slots_cannot_be_saved_up(self):
        def go(hold):
            s = Sim(Params(late_hold=hold), 1)
            s.burst(10000, 3, 2)
            s.at(20, lambda: [setattr(u, "away", (20, 130)) for u in s.users if not u.admitted])
            s.run(131)
            nb = [u.not_before for u in s.users if u.not_before is not None]
            return max(sum(b <= t <= b + hold for b in nb) for t in range(131, 400))
        self.assertLess(go(10), 600)
        self.assertGreater(go(120), 3000)

    def test_nobody_is_stranded_when_nodes_die(self):
        s = Sim(Params(nodes=4, redis_rtt=0.5), 1)
        s.burst(2000, 3, 30)
        s.at(20.1, lambda: [s.drop_node() for _ in range(3)])
        s.run(120)
        self.assertEqual(stranded(s), 0)
        self.assertTrue(all(u.admitted for u in s.users))

    def test_failover_at_once_gives_no_duplicates(self):
        def go(seed, **k):
            s = Sim(Params(**k), seed)
            s.snapshots = True
            s.arrivals(300, 10, 30)
            s.at(20, lambda: s.redis.fail_over(20, 0.04))
            s.run(30)
            return duplicates(s)
        self.assertEqual(sum(go(i) for i in range(1, 41)), 0)
        self.assertGreater(sum(go(i, bug_no_run_id=True) for i in range(1, 41)), 0)

    def test_a_node_back_after_almost_5_s_is_still_heard(self):
        def go(seed, **k):
            s = Sim(Params(nodes=2, **k), seed)
            s.snapshots = True
            s.arrivals(300, 18, 27)
            s.at(20, lambda: s.redis.fail_over(20, 0.04))
            s.at(20, lambda: setattr(s.nodes[1], "cut_until", 24.999))
            s.run(35)
            return duplicates(s)
        self.assertEqual(sum(go(i) for i in range(1, 31)), 0)
        self.assertGreater(sum(go(i, recover=5) for i in range(1, 31)), 0)

    def test_nobody_obedient_is_late_after_a_pause(self):
        s = Sim(Params(), 1)
        s.burst(3000, 8, 1)
        for n in s.nodes:
            s.at(15, lambda n=n: setattr(n, "rate", 0))
            s.at(40, lambda n=n: setattr(n, "rate", 50.0))
        s.run(110)
        self.assertEqual(sum(u.not_before is not None for u in s.users), 0)
        self.assertTrue(all(u.admitted for u in s.users))

    def test_lost_and_slow_replies(self):
        for kw in (dict(lose_reply=0.05), dict(slow_reply=0.2), dict(lose_reply=0.05, slow_reply=0.2)):
            s = outage(Params(**kw))
            self.assertEqual(duplicates(s), 0)
            self.assertEqual(sum(n.back for n in s.all_nodes), 0)
            self.assertLessEqual(extremes(s.admissions, 20, 90)[1], 525)
            self.assertEqual(stranded(s), 0)


class Script(unittest.TestCase):
    """The script and the node rules, one call at a time."""
    def setUp(self):
        self.r = Redis(Params())
        self.gen = self.call(0)["gen"]
        self.t = 0.0
        self.go(10)

    def call(self, t, **k):
        return self.r.script(t, dict(dict(gen=None, serving=0, late=0, expired=0, tail=0, take=0, claims={}), **k))

    def go(self, until, step=0.25, **k):
        while self.t < until:
            self.t += step
            a = self.call(self.t, gen=self.gen, **k)
        return a

    def test_an_old_generation_cannot_take_over_a_queue_in_use(self):
        self.assertEqual(self.call(10.1, gen=self.gen, take=10)["count"], 10)
        self.call(13, gen=self.gen, tail=10)            # silence: recovery is open again
        self.assertEqual(self.call(13.1, gen="OLD", tail=3)["gen"], self.gen)

    def test_a_small_step_back_of_the_clock_pays_nothing_twice(self):
        self.call(10.1, gen=self.gen, take=1000)
        self.go(15, tail=1000)
        before = self.r.s["serving"]
        self.call(self.t - 1, gen=self.gen)
        self.call(self.t, gen=self.gen)
        self.assertEqual(self.r.s["serving"], before)

    def test_a_slow_single_node_still_moves(self):
        self.call(10.1, gen=self.gen, take=100)
        self.go(100, step=1.6)
        self.assertGreater(self.r.s["serving"], 99)

    def test_turns_grow_old_with_sparse_calls(self):
        self.call(10.1, gen=self.gen, take=9000)
        a = self.go(300, step=2)
        self.assertGreater(a["expired"], a["serving"] - 50 * 125)
        self.assertGreater(a["late"], a["serving"] - 50 * 25)

    def test_a_pause_takes_back_the_headroom(self):
        self.assertEqual(self.r.s["serving"], 25)
        a = self.call(10.1, gen=self.gen, take=20, rate=0)
        self.assertGreater(a["first"], a["serving"])

    def test_the_ring_never_grows(self):
        self.go(1500)
        self.assertLessEqual(len(self.r.s["ring"]), 700)

    def test_only_a_call_made_after_the_news_ends_recovery(self):
        """Every order of sending, running and answering five calls around a loss of data."""
        def go(rng, **k):
            s = Sim(Params(nodes=1), 1)
            s.run(10)
            n = s.nodes[0]
            base, t = n.sent, sorted(rng.random() * 3 for _ in range(5))
            events, ran, heard, wrong = [], {}, False, 0
            for i, sent in enumerate(t):
                run = sent + rng.random() * 1.5
                events += [(sent, 0, i), (run, 1, i), (run + rng.random() * 1.5, 2, i)]
            lost, over = sorted(rng.random() * 4 for _ in range(2))
            good = False                         # a run after the recovery has been heard
            for at, what, i in sorted(events):
                if what == 0:
                    n.sent = base + i + 1
                elif what == 1:
                    ran[i] = 0 if at < lost else 1 if at < over else 2
                else:
                    n.apply(n.gen, dict(gen=n.gen, known=True, serving=1, late=0, expired=0, tail=i, recovering=ran[i] == 1,
                                        first=0, count=0), lambda res: None, math.inf if k else base + i + 1)
                    heard, good = heard or ran[i] == 1, good or ran[i] == 2
                    wrong += heard and n.can_take() and not good
            return wrong
        self.assertEqual(sum(go(random.Random(i)) for i in range(5000)), 0)
        self.assertGreater(sum(go(random.Random(i), order_ignored=True) for i in range(500)), 0)

    def test_a_generation_made_in_recovery_never_replaces_a_settled_one(self):
        """Data lost twice, and both times a fresh node is the first to call."""
        old = dict(gen=self.gen, known=True, tail=100, serving=37)
        self.r.wipe()
        new = self.call(10.1)
        self.assertFalse(new["known"])
        fresh = dict(gen=new["gen"], known=new["known"])
        self.assertEqual(self.call(10.2, **old)["gen"], self.gen)
        self.r.wipe()
        self.call(10.3, **fresh)
        a = self.call(10.4, **old)
        self.assertEqual((a["gen"], a["known"], a["serving"], a["tail"]), (self.gen, True, 37, 100))
        self.assertEqual(self.call(10.5, **fresh)["gen"], self.gen)

    def test_a_generation_is_settled_when_recovery_ends(self):
        r = Redis(Params())
        a = r.script(0, dict(gen=None, serving=0, late=0, expired=0, tail=0, take=0, claims={}))
        t = 0
        while a["recovering"]:
            self.assertFalse(a["known"])
            t += .25
            a = r.script(t, dict(a, take=0, claims={}))
        self.assertTrue(a["known"])

    def test_redis_counts_as_lost_two_seconds_after_the_newest_answered_call(self):
        s = Sim(Params(nodes=1), 1)
        s.run(10)
        n = s.nodes[0]
        res = dict(gen=n.gen, known=True, serving=1, late=0, expired=0, tail=1, recovering=False, first=0, count=0)
        n.sent += 3
        n.apply(n.gen, res, lambda res: None, n.sent - 1, 20.0)
        s.now = 22.0
        self.assertTrue(n.can_take())
        s.now = 22.01
        self.assertFalse(n.can_take())
        n.apply(n.gen, res, lambda res: None, n.sent - 2, 19.9)    # an old answer, landed late
        self.assertFalse(n.can_take())
        n.apply(n.gen, res, lambda res: None, n.sent, 21.9)
        self.assertTrue(n.can_take())

    def test_slow_answers_alone_do_not_make_redis_lost(self):
        """Every call takes almost the whole deadline: numbers are still given out."""
        s = Sim(Params(nodes=1, redis_rtt=1.49), 1)
        s.run(20)
        n, seen = s.nodes[0], []
        for i in range(400):
            s.at(20 + i * .01, lambda: seen.append(n.can_take()))
        s.run(25)
        self.assertEqual((len(seen), all(seen)), (400, True))

    def test_no_reply_counts_after_the_deadline(self):
        s = Sim(Params(nodes=1, slow_call=1, slow_reply=1, lose_reply=.1), 1)
        n, sent, late, lost = s.nodes[0], {}, [], [0]
        call, apply = n.call, n.apply

        def made(take, done):
            call(take, done)
            sent[n.sent] = s.now

        def got(asked, res, done, no, made):
            late.append(s.now - sent[no] > 1.5 + 1e-6)
            lost[0] += res is None
            apply(asked, res, done, no, made)
        n.call, n.apply = made, got
        s.run(100)
        self.assertFalse(any(late))
        self.assertGreater(lost[0], 0)
        self.assertGreater(len(late), 300)

    def test_a_reply_on_the_deadline_still_counts(self):
        for start in (10, 10.1, 11.3):       # the two halves of the trip may add up to a hair more than 1.5
            s = Sim(Params(nodes=1), 1)
            s.run(start)
            s.p.redis_rtt = 1.5
            got = []
            s.nodes[0].call(0, got.append)
            s.run(start + 2)
            self.assertEqual([r is not None for r in got], [True], start)

    def test_the_deadline_passes_while_a_call_is_still_on_its_way(self):
        s = Sim(Params(nodes=1), 1)
        s.run(10)
        s.p.redis_rtt = 4
        got = []
        s.nodes[0].call(0, lambda res: got.append((s.now, res)))
        s.run(11.4)
        self.assertEqual(got, [])
        s.run(11.6)                          # the script itself runs at 12
        self.assertEqual([(round(at, 6), r) for at, r in got], [(11.5, None)])
        s.run(20)
        self.assertEqual(len(got), 1)

    def test_a_node_cut_off_stops_ageing_turns(self):
        """Its `late` stands still too: it goes on admitting a number at once, long after 10 s."""
        s = Sim(Params(nodes=2, claim_window=30), 1)
        s.burst(100, 3, .1)
        s.at(10, lambda: setattr(s.nodes[1], "cut_until", math.inf))
        s.run(100)
        u = User(s)
        u.gen, u.n = s.nodes[1].gen, 1
        self.assertEqual([n.poll(u) for n in s.nodes], ["expired", "admitted"])

    def test_a_node_cut_off_keeps_giving_late_slots(self):
        """The bound counts until the node that answers knows of the end, not until Redis does."""
        s = Sim(Params(nodes=2, claim_window=30), 1)
        s.burst(100, 3, .1)
        s.at(25, lambda: setattr(s.nodes[1], "cut_until", math.inf))
        s.run(100)
        self.assertGreaterEqual(s.nodes[0].expired, 1)
        self.assertEqual(s.nodes[1].expired, 0)

    def test_an_overtaken_reply_changes_no_generation(self):
        s = Sim(Params(nodes=1), 1)
        s.run(10)
        n, got = s.nodes[0], []
        gen, first = n.gen, n.sent + 1
        n.sent += 2
        same = dict(gen=gen, known=True, serving=1, late=0, expired=0, tail=1, recovering=False, first=0, count=0)
        n.apply(gen, same, got.append, first + 1)
        n.apply(gen, dict(same, gen="OTHER"), got.append, first)
        self.assertEqual((n.gen, got[-1]), (gen, None))

    def test_a_reply_from_before_the_loss_does_not_end_recovery(self):
        """A paused queue: no number is higher than what Redis has, so nothing else tells old from new."""
        s = Sim(Params(nodes=1, rate=0), 1)
        s.run(10)
        n, r = s.nodes[0], s.redis
        self.assertTrue(n.can_take())
        s.now, first, second = 10, n.report(), n.report(take=1)
        r.script(10, first)
        old = r.script(10, second)                       # its reply is still under way
        r.wipe()
        r.script(10.05, dict(n.report(), gen=None))      # a fresh node makes the key again
        new = r.script(10.1, n.report())
        self.assertTrue(new["recovering"])
        n.sent += 3
        n.apply(n.gen, new, lambda res: None, n.sent)
        n.apply(n.gen, old, lambda res: None, n.sent - 1)
        self.assertFalse(n.can_take())

    def test_a_step_of_the_clock_leaves_recovery_long_enough(self):
        """A node back after 5 s reports one sync and one slow call later: 6.75 s."""
        def ends(step, **k):
            self.setUp()
            self.r.p = Params(**k)
            self.r.run_id += 1
            self.assertTrue(self.call(10.2, gen=self.gen)["recovering"])
            real = 10.2
            while True:
                real += 0.25
                if not self.call(real + (step if real > 12 else 0), gen=self.gen, take=1)["recovering"]:
                    return real - 10.2
        for step in (-3, -1.4, -0.25, 0, 0.25, 1.4, 1.5, 3, 20):
            self.assertGreaterEqual(ends(step), 6.75, step)
        self.assertLess(ends(1.5, recover=7, count_max=1.5), 6.75)

    def test_late_slots_of_one_number_are_bounded(self):
        """At most floor(D / W) + 3, D being the time from late to expired. D is under W unless `expired` stands still."""
        for d in (30, 110, 119, 121, 300, 500):
            most = max(len({slot(n, n / 7 + t / 4, 120) for t in range(4 * d + 1)}) for n in range(300))
            self.assertLessEqual(most, d // 120 + 3, d)

    def test_expired_stands_still_while_recovery_drags_on(self):
        self.r.p = Params(claim_window=30)
        self.call(10.1, gen=self.gen, take=100)
        self.go(25)
        a, late = self.go(self.t + 0.1, step=4.9), self.t
        while not a["expired"]:
            a = self.go(self.t + 0.1, step=4.9)
        self.assertGreater(self.t - late, 60)

    def test_numbers_are_whole(self):
        self.r.p = Params(max_queue=100)
        self.call(10.1, gen=self.gen, take=100)
        for t in (10.11, 10.13, 10.14):
            self.call(t, gen=self.gen, take=1)
            self.assertIsInstance(self.r.s["tail"], int)

    def test_a_turn_is_never_late_early(self):
        self.call(10.1, gen=self.gen, take=5000)
        t, served = 10.1, {}
        while t < 150:
            t += 0.25
            a = self.call(t, gen=self.gen)
            served[t] = a["serving"]
            for name, age in (("late", 10), ("expired", 120)):
                young = [v for k, v in served.items() if k > t - age]
                self.assertLessEqual(a[name], young[0] if len(young) else 0)

    def test_late_reply_about_an_old_generation_is_dropped(self):
        s = Sim(Params(nodes=1), 1)
        s.run(10)
        n = s.nodes[0]
        n.gen, n.tail, got = "NEW", 5, []
        old = dict(gen="OLD", known=True, serving=1, late=0, expired=0, tail=1, recovering=False, first=1, count=1)
        n.apply("OLD", old, got.append)
        self.assertEqual((n.gen, n.tail, got), ("NEW", 5, [None]))

    def test_a_ticket_survives_until_recovery_has_settled_the_generation(self):
        s = Sim(Params(nodes=1), 1)
        s.run(1)
        u = User(s)
        u.gen, u.n = "OTHER", 5
        self.assertEqual(s.nodes[0].poll(u), "unknown")
        s.run(10)
        u.gen = "OTHER"                 # it has got a real ticket in the meantime
        self.assertEqual(s.nodes[0].poll(u), "expired")


class Storm(unittest.TestCase):
    """Data lost again and again, slow calls, fresh nodes at every loss: nobody gives up a settled generation."""
    @staticmethod
    def one(seed, **k):
        rng = random.Random(seed)
        s = Sim(Params(nodes=2, slow_call=.5, lose_reply=.1, **k), seed)
        settled, changed = {}, []

        def look(n, apply):
            def go(*a):
                apply(*a)
                if settled.get(n.name, n.gen) != n.gen:
                    changed.append((round(s.now, 2), n.name))
                if n.known:
                    settled[n.name] = n.gen
            n.apply = go
        for n in s.nodes:
            look(n, n.apply)

        def lose():
            s.redis.wipe()
            if len(s.nodes) == 6:            # a fresh node every time, never more than six in all
                s.drop_node()
            s.add_node()
            look(s.nodes[-1], s.nodes[-1].apply)
        t = 4.0
        while t < 40:
            s.at(t, lose)
            t += rng.choice((rng.random(), rng.random() * 3, 8 + rng.random()))
        s.run(60)
        return changed

    def test_a_settled_generation_stays(self):
        self.assertEqual([i for i in range(300) if self.one(i)], [])


class Chaos(unittest.TestCase):
    """Random outages, with every node alive and back within 5 s. Whatever happens, these must hold."""
    @staticmethod
    def one(seed, **k):
        rng = random.Random(seed)
        lossy = rng.random() < .5
        s = Sim(Params(nodes=rng.randint(2, 5), workers=2, **dict(
            dict(lose_reply=.05, slow_reply=.2, slow_call=.2) if lossy else {}, **k)), seed)
        s.snapshots = True
        s.burst(1000, 9, 2)
        s.arrivals(*rng.choice(((20, 9, 60), (100, 9, 60), (300, 9, 25))))
        t = 14.0
        while t < 55:
            t += rng.uniform(0, 14)
            kind = rng.choice(("promote", "promote", "wipe", "pause", "clock"))
            down = rng.choice((0, 0, 1, 3)) if kind != "clock" else 0
            lag, cut = rng.choice((.01, .04, .2, 1)), rng.random() < .7
            skew = rng.choice((0, 0, rng.uniform(-3, 3)))
            step = rng.uniform(-3, 3)

            def fall(kind=kind, down=down, cut=cut):
                s.redis.up = down == 0
                for n in s.all_nodes:
                    if kind != "clock" and cut and rng.random() < .6:
                        n.cut_until = s.now + down + rng.random() * 5

            def rise(kind=kind, at=t, lag=lag, skew=skew, step=step):
                if kind == "promote":
                    s.redis.fail_over(at, lag, skew)
                elif kind == "wipe":
                    s.redis.wipe()
                elif kind == "clock":
                    s.redis.skew += step
                s.redis.up = True
                if kind == "promote" and rng.random() < .3:      # the clock is set right during recovery
                    s.at(s.now + rng.random() * 5, lambda: setattr(s.redis, "skew", s.redis.skew + step))
            s.at(t, fall)
            s.at(t + down, rise)
            if rng.random() < .4:                    # a fresh node, which knows nothing, joins in the middle
                s.at(t + down + rng.choice((0, rng.random() * 5)), s.add_node)
            if kind in ("promote", "wipe") and rng.random() < .6:      # data lost again during recovery
                again = rng.random() * 7
                s.at(t + down + again, rng.choice((
                    s.redis.wipe, lambda at=t + down + again, lag=lag: s.redis.fail_over(at, lag, s.redis.skew))))
                t += again
            t += down + 10         # one step of the clock per recovery
        s.run(75)
        # Lost replies leave numbers nobody holds, so the queue may need twice the time. Then nobody is left.
        end = 75 + 2 * len(s.users) / 50 + 60
        while s.now < end and not all(u.admitted for u in s.users):
            s.run(s.now + 10)
        high, worst = 0, 0
        seen = []
        for at, serving, _ in s.track:
            high = max(high, serving)
            seen.append((at, high))
            while seen[0][0] < at - 10:
                seen.pop(0)
            worst = max(worst, high - seen[0][1])
        return dict(duplicates=duplicates(s), back=sum(n.back for n in s.all_nodes), waiting=sum(not u.admitted for u in s.users),
                    requeued=sum(u.requeued > 0 for u in s.users), late=sum(u.not_before is not None for u in s.users),
                    fast=max(0, worst - 50 * (10 + 1.5 + .5) - 1))

    def check(self, seeds):
        for seed in seeds:
            bad = {k: v for k, v in self.one(seed).items() if v}
            self.assertEqual(bad, {}, "seed %d" % seed)

    def test_the_checks_can_fail(self):
        self.assertTrue(any(self.one(i, bug_no_run_id=True)["duplicates"] for i in range(1, 60)))


for _k in range(8):
    setattr(Chaos, "test_random_%d" % _k, lambda self, k=_k: self.check(range(k * 25, k * 25 + 25)))


if __name__ == "__main__":
    unittest.main()
