import gzip
import tempfile
import unittest
from pathlib import Path

from pipeline.validation import invalid_pairs as ip

PATHS_HEADER = "path_id\tpath\traw_path\tlength\torigin_asn\tflags\tset_members\troutes_v4\troutes_v6\n"
ROUTES_HEADER = "afi\tprefix\tpeer_ip\tpeer_asn\tpath_id\torigin_asn\tcommunities\totc\taggr_asn\taggr_ip\tatomic\ttimestamp\n"
# 1 -> 2 (2 not in 1's ASPA) -> 3 = peer, whose ASPA does not list 2: Invalid, origin pair (1, 2), peer pair (3, 2)
ASPAS = {1: {9}, 3: {7}}


def _feed(tmp: Path, name: str, paths, routes):
    pf, rf = tmp / f"{name}_paths.tsv.gz", tmp / f"{name}_routes.tsv.gz"
    with gzip.open(pf, "wt") as f:
        f.write(PATHS_HEADER)
        for pid, path, v4, v6 in paths:
            f.write(f"{pid}\t{path}\t{path}\t3\t{path.split()[-1]}\t\t\t{v4}\t{v6}\n")
    with gzip.open(rf, "wt") as f:
        f.write(ROUTES_HEADER)
        for pfx, pid in routes:
            f.write(f"4\t{pfx}\t192.0.2.1\t3\t{pid}\t1\t\t\t\t\t\t1\n")
    return pf, rf


class TestDetails(unittest.TestCase):
    def test_details_match_counts(self):
        tmp = Path(tempfile.mkdtemp())
        a = _feed(tmp, "f1", [("p1", "3 2 1", 2, 0), ("ok", "3 1", 1, 0)],
                  [("10.0.0.0/24", "p1"), ("10.0.1.0/24", "p1"), ("10.9.0.0/24", "ok")])
        b = _feed(tmp, "f2", [("q1", "3 2 1", 1, 0), ("q2", "3 4 2 1", 0, 1)],
                  [("10.0.0.0/24", "q1"), ("2001:db8::/32", "q2")])
        pairs, verdicts = ip.compute([a[0], b[0]], ASPAS)
        self.assertEqual(verdicts["invalid"], 3)
        rows = {(r["customer"], r["provider"], r["side"]): r for r in ip.rows(pairs, {}, {}, "T")}
        self.assertEqual(rows[(1, 2, "origin")]["invalid_paths"], 2)
        self.assertEqual(rows[(1, 2, "origin")]["routes"], 4)
        det = ip.details(pairs, [a[1], b[1]], ["f1", "f2"])
        self.assertEqual(set(det), {"1-2"})                 # origin side only
        d = det["1-2"]
        self.assertEqual(d["paths"], [{"path": "3 2 1", "routes": 3, "feeds": ["f1", "f2"]},
                                      {"path": "3 4 2 1", "routes": 1, "feeds": ["f2"]}])
        self.assertEqual(d["routes"], [["10.0.0.0/24", "f1", 0], ["10.0.0.0/24", "f2", 0], ["10.0.1.0/24", "f1", 0],
                                       ["2001:db8::/32", "f2", 1]])
        self.assertEqual((len(d["paths"]), len(d["routes"])), (rows[(1, 2, "origin")]["invalid_paths"],
                                                              rows[(1, 2, "origin")]["routes"]))
        self.assertNotIn("prefixes", d)  # only with paths_files and aspas

    def test_prefix_path_counts(self):
        tmp = Path(tempfile.mkdtemp())
        # 10.0.0.0/24: Invalid "3 2 1" in f1 and f2 (one distinct path), Unknown "5 1" in f2, flagged path in f1
        a = _feed(tmp, "f1", [("p1", "3 2 1", 1, 0), ("fl", "3 6 1", 1, 0)],
                  [("10.0.0.0/24", "p1"), ("10.0.0.0/24", "fl")])
        b = _feed(tmp, "f2", [("q1", "3 2 1", 1, 0), ("q2", "5 1", 1, 0)],
                  [("10.0.0.0/24", "q1"), ("10.0.0.0/24", "q2")])
        with gzip.open(a[0], "rt") as f:  # mark "3 6 1" as flagged
            text = f.read().replace("fl\t3 6 1\t3 6 1\t3\t1\t\t", "fl\t3 6 1\t3 6 1\t3\t1\tloop\t")
        with gzip.open(a[0], "wt") as f:
            f.write(text)
        pairs, _ = ip.compute([a[0], b[0]], ASPAS)
        det = ip.details(pairs, [a[1], b[1]], ["f1", "f2"], paths_files=[a[0], b[0]], aspas=ASPAS)
        self.assertEqual(det["1-2"]["prefixes"], {"10.0.0.0/24": [2, 1]})


if __name__ == "__main__":
    unittest.main()
