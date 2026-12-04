import unittest

from pipeline.validation import alerts as al

FEEDS = [f"f{i}" for i in range(15)]


def hop(asn, rel="provider", declared=False, evidence="strong", feeds=12, routes=10):
    return {"asn": asn, "rel": rel, "declared": declared, "routes": routes, "share": 0.5, "feeds": feeds,
            "evidence": evidence, "first_observed": "2026-11-28T20:08:08+05:30"}


def entry(asn, declared=(3356,), observed=(), group="under_declared"):
    return {"asn": asn, "rir": "apnic", "cc": "IN", "group": group,
            "declared": [{"asn": d, "rel": "provider", "seen": True} for d in declared], "observed": list(observed)}


def hyg(hour, asns, feeds=FEEDS, rpki="R"):
    t = f"2026-12-04T{hour:02d}:20:00+05:30"
    return {"generated_at": t, "as_of": f"2026-12-04T{hour:02d}:00:00+05:30", "feeds_total": len(feeds),
            "inputs": {"ris_as_of": f"2026-12-04T{hour:02d}:00:00+05:30", "rpki_as_of": rpki, "feeds": feeds},
            "asns": asns}


def run(seq, prev=None):
    docs = []
    for h in seq:
        prev = al.build(h, prev)
        docs.append(prev)
    return docs


MISSING = entry(64500, observed=[hop(3356, declared=True), hop(174)])
FIXED = entry(64500, declared=(174, 3356), observed=[hop(3356, declared=True), hop(174, declared=True)])
WEAK = entry(64500, observed=[hop(3356, declared=True), hop(174, evidence="weak", feeds=2)])
GONE = entry(64500, observed=[hop(3356, declared=True)])
CLEAN = entry(64500, observed=[hop(3356, declared=True)])


class TestFindings(unittest.TestCase):
    def test_what_counts(self):
        e = entry(64500, observed=[hop(174), hop(1299, evidence="partial"), hop(2914, evidence="weak"),
                                   hop(6939, rel="peer"), hop(9002, rel="unknown"), hop(3356, declared=True)])
        self.assertEqual(sorted(al.findings(hyg(1, [e]))), ["64500-1299", "64500-174"])

    def test_as0_counts_and_is_flagged(self):
        e = entry(64501, declared=(0,), observed=[hop(13335)], group="as0")
        f = al.findings(hyg(1, [e]))
        self.assertTrue(f["64501-13335"]["as0"])

    def test_clear_reasons(self):
        by = {64500: FIXED}
        self.assertEqual(al.clear_reason(by, 64500, 174), "added_to_aspa")
        self.assertEqual(al.clear_reason({64500: GONE}, 64500, 174), "not_seen")
        self.assertEqual(al.clear_reason({}, 64500, 174), "aspa_gone")
        self.assertEqual(al.clear_reason({64500: entry(64500, observed=[hop(174, rel="peer")])}, 64500, 174),
                         "not_provider")
        self.assertIsNone(al.clear_reason({64500: WEAK}, 64500, 174))


class TestStateMachine(unittest.TestCase):
    def test_first_run_is_quiet(self):
        d = al.build(hyg(1, [MISSING]), None)
        self.assertEqual(d["events"], [])
        self.assertEqual([(r["customer"], r["provider"], r["since"], r["seeded"]) for r in d["open"]],
                         [(64500, 174, "2026-11-28T20:08:08+05:30", True)])
        self.assertEqual(d["counts"]["open"], 1)

    def test_opens_after_two_runs_and_once(self):
        docs = run([hyg(1, [CLEAN]), hyg(2, [MISSING]), hyg(3, [MISSING]), hyg(4, [MISSING])])
        self.assertEqual([d["run"]["opened"] for d in docs], [0, 0, 1, 0])
        ev = docs[2]["events"][0]
        self.assertEqual((ev["type"], ev["customer"], ev["provider"], ev["feeds"], ev["feeds_total"]),
                         ("opened", 64500, 174, 12, 15))
        self.assertEqual(ev["id"], "64500-174-opened-202612040300")
        self.assertEqual(docs[3]["events"], docs[2]["events"])

    def test_one_hour_blip_never_opens(self):
        docs = run([hyg(1, [CLEAN]), hyg(2, [MISSING]), hyg(3, [CLEAN]), hyg(4, [MISSING])])
        self.assertEqual(sum(d["run"]["opened"] for d in docs), 0)

    def test_clears_after_two_runs_with_reason(self):
        docs = run([hyg(1, [CLEAN]), hyg(2, [MISSING]), hyg(3, [MISSING]), hyg(4, [FIXED]), hyg(5, [FIXED])])
        self.assertEqual(docs[3]["run"]["cleared"], 0)
        self.assertEqual(docs[3]["counts"]["open"], 1)
        self.assertEqual(docs[4]["run"]["cleared"], 1)
        ev = docs[4]["events"][0]
        self.assertEqual((ev["type"], ev["reason"], ev["since"]), ("cleared", "added_to_aspa", docs[2]["generated_at"]))
        self.assertEqual(docs[4]["open"], [])

    def test_weak_does_not_clear_but_fades(self):
        docs = run([hyg(1, [MISSING]), hyg(2, [WEAK]), hyg(3, [WEAK]), hyg(4, [WEAK]), hyg(5, [MISSING])])
        self.assertEqual(sum(d["run"]["cleared"] for d in docs), 0)
        self.assertTrue(docs[3]["open"][0]["fading"])
        self.assertFalse(docs[4]["open"][0]["fading"])
        self.assertEqual(sum(d["run"]["opened"] for d in docs), 0)

    def test_clear_streak_resets(self):
        docs = run([hyg(1, [MISSING]), hyg(2, [GONE]), hyg(3, [MISSING]), hyg(4, [GONE])])
        self.assertEqual(sum(d["run"]["cleared"] for d in docs), 0)

    def test_same_data_rerun_changes_nothing(self):
        d1 = al.build(hyg(1, [CLEAN]), None)
        d2 = al.build(hyg(2, [MISSING]), d1)
        d3 = al.build(hyg(2, [MISSING]), d2)
        self.assertIs(d3, d2)
        self.assertEqual(d3["pending"], {"64500-174": 1})

    def test_new_rpki_data_alone_is_a_new_run(self):
        d = run([hyg(1, [CLEAN]), hyg(2, [MISSING])])[-1]
        d = al.build(hyg(2, [MISSING], rpki="R2"), d)
        self.assertEqual(d["run"]["opened"], 1)

    def test_feed_change_holds_opens_and_not_seen_clears(self):
        more = FEEDS + ["f15"]
        docs = run([hyg(1, [CLEAN]), hyg(2, [MISSING]), hyg(3, [MISSING], feeds=more), hyg(4, [MISSING], feeds=more)])
        self.assertTrue(docs[2]["run"]["feeds_changed"])
        self.assertEqual(docs[2]["run"]["opened"], 0)
        self.assertEqual(docs[3]["run"]["opened"], 1)
        docs = run([hyg(1, [MISSING]), hyg(2, [GONE]), hyg(3, [GONE], feeds=more)])
        self.assertEqual(docs[2]["run"]["cleared"], 0)
        docs = run([hyg(1, [MISSING]), hyg(2, [FIXED]), hyg(3, [FIXED], feeds=more)])
        self.assertEqual(docs[2]["run"]["cleared"], 1)

    def test_cap_spreads_events_over_runs(self):
        many = [entry(65000 + i, observed=[hop(3356, declared=True), hop(174, routes=i)]) for i in range(al.MAX_EVENTS + 5)]
        clean = [entry(65000 + i, observed=[hop(3356, declared=True)]) for i in range(al.MAX_EVENTS + 5)]
        docs = run([hyg(1, clean), hyg(2, many), hyg(3, many), hyg(4, many)])
        self.assertEqual(docs[2]["run"]["opened"], al.MAX_EVENTS)
        self.assertTrue(docs[2]["run"]["unusual"])
        self.assertEqual(docs[2]["run"]["waiting"], 5)
        self.assertEqual(docs[3]["run"]["opened"], 5)
        self.assertEqual(docs[3]["counts"]["open"], al.MAX_EVENTS + 5)

    def test_old_events_dropped(self):
        d = run([hyg(1, [CLEAN]), hyg(2, [MISSING]), hyg(3, [MISSING])])[-1]
        d["events"][0]["at"] = "2026-10-01T00:00:00+05:30"
        d = al.build(hyg(4, [MISSING]), d)
        self.assertEqual(d["events"], [])


if __name__ == "__main__":
    unittest.main()
