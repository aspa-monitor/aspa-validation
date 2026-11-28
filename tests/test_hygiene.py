import gzip
import tempfile
import unittest
from collections import Counter
from datetime import date
from pathlib import Path

from pipeline.validation import fetch
from pipeline.validation import hygiene as hy

HEADER = "path_id\tpath\traw_path\tlength\torigin_asn\tflags\tset_members\troutes_v4\troutes_v6\n"


def _paths(tmp: Path, name: str, rows) -> Path:
    p = tmp / name
    with gzip.open(p, "wt") as f:
        f.write(HEADER)
        for path, flags, v4, v6 in rows:
            f.write(f"x\t{path}\t{path}\t{len(path.split())}\t{path.split()[-1]}\t{flags}\t\t{v4}\t{v6}\n")
    return p


def _rels(text: str) -> hy.Relations:
    tmp = Path(tempfile.mkdtemp()) / "r.txt"
    tmp.write_text(text)
    return hy.Relations.read(tmp)


class TestInputs(unittest.TestCase):
    def test_paths_hops_feeds_and_flags(self):
        tmp = Path(tempfile.mkdtemp())
        f1 = _paths(tmp, "a.tsv.gz", [("7018 3356 64500", "", 3, 1), ("7018 64666 64500", "loop", 9, 9)])
        f2 = _paths(tmp, "b.tsv.gz", [("174 3356 64500", "", 2, 0), ("174 64501 64500", "", 1, 0)])
        up, feeds, origin = hy.read_paths([f1, f2], {64500, 3356})
        self.assertEqual(up[64500], Counter({3356: 6, 64501: 1}))   # flagged path skipped
        self.assertEqual(feeds[64500], Counter({3356: 2, 64501: 1}))
        self.assertEqual(up[3356], Counter({7018: 4, 174: 2}))
        self.assertEqual(origin[64500], 7)

    def test_relations(self):
        r = _rels("# comment\n3356|64500|-1|bgp\n64500|64501|0|bgp\n64500|64510|-1|bgp\n")
        self.assertEqual([r.rel(64500, x) for x in (3356, 64501, 64510, 1)], ["provider", "peer", "customer", "unknown"])

    def test_delegations(self):
        tmp = Path(tempfile.mkdtemp()) / "nro"
        tmp.write_text("nro|*|asn|*|1|summary\napnic|IN|asn|64500|2|20200101|assigned|x|e-stats\n"
                       "ripencc|NL|asn|64600|1|20200101|available|x|e-stats\n")
        self.assertEqual(hy.read_delegations(tmp), {64500: ("apnic", "IN"), 64501: ("apnic", "IN")})

    def test_caida_months(self):
        self.assertEqual(fetch.months_back(date(2026, 2, 10), 3), ["20260201", "20260101", "20251201"])


class TestClassify(unittest.TestCase):
    R = _rels("3356|64500|-1\n174|64500|-1\n64500|64501|0\n")

    def c(self, declared, up, feeds, total=15):
        return hy.classify(64500, declared, Counter(up), Counter(feeds), self.R, total, {}, "T")

    def test_groups(self):
        self.assertEqual(self.c([0], {}, {})["group"], "as0")
        self.assertEqual(self.c([3356], {}, {})["group"], "not_visible")
        self.assertEqual(self.c([3356], {3356: 5}, {3356: 15})["group"], "match")
        self.assertEqual(self.c([3356, 174], {3356: 5}, {3356: 15})["group"], "over_declared_only")
        r = self.c([3356], {3356: 5, 174: 5}, {3356: 15, 174: 12})
        self.assertEqual((r["group"], r["missing"], r["evidence"]), ("under_declared", [174], "strong"))
        r = self.c([3356, 1299], {174: 9, 3356: 1}, {174: 2, 3356: 15})
        self.assertEqual((r["group"], r["evidence"], r["declared_not_seen"]), ("under_and_over", "weak", [1299]))

    def test_peer_and_unknown_do_not_make_under_declared(self):
        r = self.c([3356], {3356: 5, 64501: 5, 9999: 5}, {3356: 15, 64501: 15, 9999: 15})
        self.assertEqual((r["group"], r["missing"], r["missing_unknown_rel"]), ("match", [], [9999]))

    def test_observed_fields_and_evidence_tiers(self):
        r = self.c([3356], {3356: 3, 174: 1}, {3356: 10, 174: 4})
        self.assertEqual(r["observed"][0], {"asn": 3356, "rel": "provider", "declared": True, "routes": 3,
                                            "share": 0.75, "feeds": 10, "evidence": "strong", "first_observed": "T"})
        self.assertEqual(r["observed"][1]["evidence"], "partial")
        self.assertEqual(hy.evidence(3, 15), "weak")
        self.assertEqual(hy.evidence(4, 15), "partial")
        self.assertEqual(hy.evidence(10, 15), "strong")

    def test_first_observed_carried_forward(self):
        r = hy.classify(64500, [3356], Counter({3356: 1, 174: 1}), Counter({3356: 1, 174: 1}), self.R, 15,
                        {3356: "EARLIER"}, "NOW")
        self.assertEqual({o["asn"]: o["first_observed"] for o in r["observed"]}, {3356: "EARLIER", 174: "NOW"})


class TestBuild(unittest.TestCase):
    def test_build_counts_and_history(self):
        tmp = Path(tempfile.mkdtemp())
        f = _paths(tmp, "a.tsv.gz", [("7018 3356 64500", "", 1, 0), ("7018 174 64502", "", 1, 0)])
        aspas = {"as_of": "A", "aspas": [{"customer_asn": 64500, "providers": [3356], "tas": ["apnic"]},
                                         {"customer_asn": 64502, "providers": [3356], "tas": ["ripe"]}]}
        hist = {"customers": {"64500": {"first_seen": "F", "last_change": "L",
                                         "changes": [{"at": "F"}, {"at": "L"}]}}}
        rels = _rels("3356|64500|-1\n174|64502|-1\n")
        doc = hy.build(aspas, hist, [f], rels, {64500: ("apnic", "IN"), 64502: ("ripencc", "NL")}, None, {})
        self.assertEqual(doc["counts"]["by_group"], {"match": 1, "under_and_over": 1})
        self.assertEqual(doc["counts"]["by_cc"], {"IN": {"match": 1}, "NL": {"under_and_over": 1}})
        a, b = doc["asns"]
        self.assertEqual(a["aspa"], {"first_seen": "F", "last_change": "L", "changes": 1})
        self.assertIsNone(b["aspa"])
        self.assertEqual((b["rir"], b["tas"], b["missing"]), ("ripencc", ["ripencc"], [174]))  # TAL ripe → ripencc

    def test_undelegated_asn_and_as0_keeps_observed(self):
        tmp = Path(tempfile.mkdtemp())
        f = _paths(tmp, "a.tsv.gz", [("7018 3356 64500", "", 1, 0)])
        aspas = {"as_of": "A", "aspas": [{"customer_asn": 64500, "providers": [0], "tas": ["arin"]}]}
        doc = hy.build(aspas, None, [f], _rels("3356|64500|-1|bgp\n"), {}, None, {})
        r = doc["asns"][0]
        self.assertEqual((r["rir"], r["cc"], r["group"], r["missing"]), ("unknown", "ZZ", "as0", [3356]))
        self.assertEqual(r["observed"][0]["asn"], 3356)
        self.assertEqual(doc["counts"]["by_cc"], {"ZZ": {"as0": 1}})


if __name__ == "__main__":
    unittest.main()
