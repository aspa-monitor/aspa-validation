"""ASPA hygiene: compare each ASPA's declared providers with the upstreams seen in BGP.

  python -m pipeline.validation.hygiene --inputs inputs --previous prev/hygiene.json.gz --out dist

inputs/ (fetched by pipeline.validation.fetch):
  ris-manifest.json, <source>_paths.tsv.gz     ris-routing-data "latest" (one paths file per feed)
  aspas.json, aspa-history.json.gz (optional)  rpki-aspa-data "latest"
  <YYYYMMDD>.as-rel2.txt.bz2                   CAIDA AS relationships (serial-2), newest month available
  nro-delegated-stats                          combined RIR delegation stats (registry and country per ASN)

Method (same as the first-pass APRICOT 2027 analysis):
- An AS path "A B C" (collector side first, origin last) means B received the route directly from C, and A from B.
  So for every hop the AS on the right is the customer side and the AS on the left is the neighbour that received
  the route from it: an "observed upstream". Paths with any flag (AS_SET, loop, private/reserved ASN, …) are skipped.
- CAIDA says whether that neighbour is the AS's provider, peer or customer (or nothing: "unknown").
- missing = observed providers not in the ASPA; declared_not_seen = ASPA providers never seen as an upstream.
- Group: as0 (ASPA lists only AS0) / not_visible (no observed upstream) / under_and_over / under_declared /
  over_declared_only / match.
- Evidence of a hop = share of feeds that saw it: strong (>= 2/3), partial (>= 1/4), weak (below). A single feed
  cannot confirm a hop; the page must keep weak cases apart. CAIDA's inference can be wrong (domestic peers
  labelled as providers), which is why every hop also carries its share of the AS's routes.
"""
from __future__ import annotations

import argparse
import bz2
import gzip
import hashlib
import json
import sys
from collections import Counter, defaultdict
from pathlib import Path

from pipeline.validation.timefmt import now_ist

SCHEMA_VERSION = 1
STRONG, PARTIAL = 2 / 3, 1 / 4
CAIDA_CITATION = "The CAIDA AS Relationships Dataset, {date}, https://www.caida.org/catalog/datasets/as-relationships/"


# ---------------------------------------------------------------------------- inputs

def read_delegations(path: Path) -> dict[int, tuple[str, str]]:
    """NRO combined stats → {asn: (registry, cc)} for allocated/assigned ASNs."""
    out = {}
    with open(path) as f:
        for line in f:
            p = line.rstrip("\n").split("|")
            if len(p) >= 7 and p[2] == "asn" and p[6] in ("allocated", "assigned"):
                start, n = int(p[3]), int(p[4])
                for a in range(start, start + n):
                    out[a] = (p[0], p[1])
    return out


class Relations:
    """CAIDA serial-2 as-rel2: 'a|b|-1' = a is b's provider; 'a|b|0' = peers."""

    def __init__(self):
        self.providers, self.customers, self.peers = defaultdict(set), defaultdict(set), defaultdict(set)

    @classmethod
    def read(cls, path: Path) -> "Relations":
        r = cls()
        opener = bz2.open if str(path).endswith(".bz2") else open
        with opener(path, "rt") as f:
            for line in f:
                if line.startswith("#"):
                    continue
                a, b, rel = line.strip().split("|")[:3]
                a, b = int(a), int(b)
                if rel == "-1":
                    r.providers[b].add(a)
                    r.customers[a].add(b)
                else:
                    r.peers[a].add(b)
                    r.peers[b].add(a)
        return r

    def rel(self, asn: int, neighbour: int) -> str:
        """The neighbour's role from asn's point of view."""
        if neighbour in self.providers.get(asn, ()):
            return "provider"
        if neighbour in self.peers.get(asn, ()):
            return "peer"
        if neighbour in self.customers.get(asn, ()):
            return "customer"
        return "unknown"


def read_paths(files: list[Path], wanted: set[int]):
    """→ (up, feeds, origin_routes).

    up[c][u] = routes (v4+v6, summed over feeds) where u received the route directly from c;
    feeds[c][u] = number of feed files with that hop; origin_routes[c] = routes c originates.
    Only customers in `wanted` are counted (origin_routes is counted for all).
    """
    up: dict[int, Counter] = defaultdict(Counter)
    feeds: dict[int, Counter] = defaultdict(Counter)
    origin_routes: Counter = Counter()
    for fn in files:
        seen_here: set[tuple[int, int]] = set()
        with gzip.open(fn, "rt") as f:
            header = f.readline().rstrip("\n").split("\t")
            col = {name: i for i, name in enumerate(header)}
            ip, ifl, i4, i6 = col["path"], col["flags"], col["routes_v4"], col["routes_v6"]
            for line in f:
                p = line.rstrip("\n").split("\t")
                if p[ifl] or not p[ip]:
                    continue
                path = [int(x) for x in p[ip].split()]
                n = int(p[i4] or 0) + int(p[i6] or 0)
                origin_routes[path[-1]] += n
                for i in range(1, len(path)):
                    c, u = path[i], path[i - 1]
                    if c in wanted and c != u:
                        up[c][u] += n
                        seen_here.add((c, u))
        for c, u in seen_here:
            feeds[c][u] += 1
    return up, feeds, origin_routes


# ---------------------------------------------------------------------------- classification

def evidence(feed_count: int, feeds_total: int) -> str:
    share = feed_count / feeds_total if feeds_total else 0
    return "strong" if share >= STRONG else "partial" if share >= PARTIAL else "weak"


_ORDER = {"strong": 0, "partial": 1, "weak": 2}


def classify(asn: int, declared: list[int], up: Counter, feeds: Counter, rels: Relations, feeds_total: int,
             first_observed: dict[int, str], now: str) -> dict:
    decl = set(declared)
    total = sum(up.values())
    observed = []
    for u, routes in sorted(up.items(), key=lambda kv: (-kv[1], kv[0])):
        observed.append({"asn": u, "rel": rels.rel(asn, u), "declared": u in decl, "routes": routes,
                         "share": round(routes / total, 4) if total else 0.0, "feeds": feeds[u],
                         "evidence": evidence(feeds[u], feeds_total),
                         "first_observed": first_observed.get(u, now)})
    obs = {o["asn"] for o in observed}
    missing = [o for o in observed if o["rel"] == "provider" and not o["declared"]]
    row = {
        "declared": [{"asn": d, "rel": rels.rel(asn, d) if d else "as0", "seen": d in obs} for d in sorted(decl)],
        "observed": observed,
        "missing": [o["asn"] for o in missing],
        "missing_unknown_rel": [o["asn"] for o in observed if o["rel"] == "unknown" and not o["declared"]],
        "declared_not_seen": sorted(d for d in decl if d and d not in obs),
    }
    if decl <= {0}:
        group = "as0"
    elif not observed:
        group = "not_visible"
    elif missing and row["declared_not_seen"]:
        group = "under_and_over"
    elif missing:
        group = "under_declared"
    elif row["declared_not_seen"]:
        group = "over_declared_only"
    else:
        group = "match"
    row["group"] = group
    row["evidence"] = min((o["evidence"] for o in missing), key=_ORDER.get) if missing else None
    return row


def aspa_age(entry: dict | None) -> dict | None:
    if not entry:
        return None
    return {"first_seen": entry["first_seen"], "last_change": entry["last_change"],
            "changes": sum(1 for c in entry["changes"][1:])}


def build(aspas_doc: dict, history: dict | None, paths: list[Path], rels: Relations,
          delegations: dict[int, tuple[str, str]], previous: dict | None, inputs: dict) -> dict:
    aspas = {int(a["customer_asn"]): a for a in aspas_doc["aspas"]}
    up, feeds, origin_routes = read_paths(paths, set(aspas))
    now = now_ist()
    prev_first = {}
    if previous:
        for r in previous.get("asns", []):
            prev_first[r["asn"]] = {o["asn"]: o["first_observed"] for o in r["observed"]}
    hist_c = (history or {}).get("customers", {})
    rows = []
    for asn in sorted(aspas):
        a = aspas[asn]
        reg, cc = delegations.get(asn, (None, None))
        row = {"asn": asn, "rir": reg, "cc": cc, "tas": a.get("tas")}
        row.update(classify(asn, a["providers"], up.get(asn, Counter()), feeds.get(asn, Counter()), rels,
                            len(paths), prev_first.get(asn, {}), now))
        row["origin_routes"] = origin_routes.get(asn, 0)
        row["aspa"] = aspa_age(hist_c.get(str(asn)))
        rows.append(row)
    by_group = Counter(r["group"] for r in rows)
    by_rir: dict[str, Counter] = defaultdict(Counter)
    by_cc: dict[str, Counter] = defaultdict(Counter)
    for r in rows:
        by_rir[r["rir"] or "unknown"][r["group"]] += 1
        by_cc[r["cc"] or "ZZ"][r["group"]] += 1
    return {
        "schema_version": SCHEMA_VERSION,
        "generated_at": now,
        "as_of": inputs.get("ris_as_of"),
        "inputs": inputs,
        "feeds_total": len(paths),
        "evidence_thresholds": {"strong": round(STRONG, 3), "partial": PARTIAL},
        "counts": {"asns": len(rows), "by_group": dict(sorted(by_group.items())),
                   "by_evidence": dict(sorted(Counter(r["evidence"] or "none" for r in rows).items())),
                   "by_rir": {k: dict(sorted(v.items())) for k, v in sorted(by_rir.items())},
                   "by_cc": {k: dict(sorted(v.items())) for k, v in sorted(by_cc.items())}},
        "asns": rows,
    }


# ---------------------------------------------------------------------------- CLI

def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--inputs", type=Path, default=Path("inputs"))
    ap.add_argument("--previous", type=Path)
    ap.add_argument("--out", type=Path, default=Path("dist"))
    ap.add_argument("--latest", type=Path, default=Path("latest"))
    args = ap.parse_args()
    i = args.inputs

    ris = json.loads((i / "ris-manifest.json").read_text())
    if ris.get("schema_version") != 1:
        sys.exit(f"ris-routing-data schema_version {ris.get('schema_version')} not supported")
    paths = [i / s["files"]["paths"]["asset"] for s in ris["sources"]]
    aspas_doc = json.loads((i / "aspas.json").read_text())
    if aspas_doc.get("schema_version") != 1:
        sys.exit(f"rpki-aspa-data schema_version {aspas_doc.get('schema_version')} not supported")
    history = None
    if (i / "aspa-history.json.gz").exists():
        with gzip.open(i / "aspa-history.json.gz", "rt") as f:
            history = json.load(f)
        if history.get("schema_version") != 1:
            history = None
    caida = sorted(i.glob("*.as-rel2.txt.bz2"))[-1]
    caida_date = caida.name.split(".")[0]
    previous = None
    if args.previous and args.previous.exists():
        with gzip.open(args.previous, "rt") as f:
            previous = json.load(f)
        if previous.get("schema_version") != SCHEMA_VERSION:
            previous = None
    nro = i / "nro-delegated-stats"
    inputs = {
        "ris_as_of": ris["as_of"], "rpki_as_of": aspas_doc["as_of"],
        "aspa_history_as_of": history["as_of"] if history else None,
        "caida_file": f"{caida_date}.as-rel2",
        "caida_citation": CAIDA_CITATION.format(date=f"{caida_date[:4]}-{caida_date[4:6]}"),
        "nro_stats_line": nro.open().readline().strip(),
        "feeds": [s["name"] for s in ris["sources"]],
    }
    doc = build(aspas_doc, history, paths, Relations.read(caida), read_delegations(nro), previous, inputs)

    args.out.mkdir(parents=True, exist_ok=True)
    out = args.out / "hygiene.json.gz"
    with gzip.open(out, "wt", compresslevel=9) as f:
        f.write(json.dumps(doc, separators=(",", ":")) + "\n")
    manifest = {"schema_version": SCHEMA_VERSION, "generated_at": doc["generated_at"], "as_of": doc["as_of"],
                "inputs": inputs, "counts": {k: doc["counts"][k] for k in ("asns", "by_group", "by_evidence")},
                "files": {"hygiene": {"asset": out.name, "bytes": out.stat().st_size, "sha256": _sha256(out)}}}
    (args.out / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    args.latest.mkdir(parents=True, exist_ok=True)
    (args.latest / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps(manifest["counts"], indent=1))
    ap_rows = [r for r in doc["asns"] if r["rir"] == "apnic"]
    print("apnic:", dict(Counter(r["group"] for r in ap_rows)))


if __name__ == "__main__":
    main()
