"""One validation run: ASPA hygiene and ASPA-invalid pairs from the fetched inputs.

  python -m pipeline.validation.run --inputs inputs --previous prev --out dist --latest latest

--previous holds the previous run's hygiene.json.gz, invalid_pairs.json.gz and alerts.json (any may be missing);
they carry each hop's and each pair's first_observed forward, and the alerts' open findings and counters.
"""
from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import sys
from collections import Counter
from pathlib import Path

from pipeline.validation import alerts, hygiene, invalid_pairs

SCHEMA_VERSION = 1


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _read_gz(path: Path) -> dict | None:
    if not path or not path.exists():
        return None
    with gzip.open(path, "rt") as f:
        doc = json.load(f)
    return doc if doc.get("schema_version") == SCHEMA_VERSION else None


def _write_gz(doc: dict, path: Path) -> None:
    with gzip.open(path, "wt", compresslevel=9) as f:
        f.write(json.dumps(doc, separators=(",", ":")) + "\n")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--inputs", type=Path, default=Path("inputs"))
    ap.add_argument("--previous", type=Path, default=Path("prev"))
    ap.add_argument("--out", type=Path, default=Path("dist"))
    ap.add_argument("--latest", type=Path, default=Path("latest"))
    args = ap.parse_args()
    i = args.inputs

    ris = json.loads((i / "ris-manifest.json").read_text())
    if ris.get("schema_version") != 1:
        sys.exit(f"ris-routing-data schema_version {ris.get('schema_version')} not supported")
    paths = [i / s["files"]["paths"]["asset"] for s in ris["sources"]]
    routes_files = [i / s["files"]["routes"]["asset"] for s in ris["sources"]]
    feed_names = [s["name"] for s in ris["sources"]]
    aspas_doc = json.loads((i / "aspas.json").read_text())
    if aspas_doc.get("schema_version") != 1:
        sys.exit(f"rpki-aspa-data schema_version {aspas_doc.get('schema_version')} not supported")
    history = _read_gz(i / "aspa-history.json.gz")
    caida = sorted(i.glob("*.as-rel2.txt.bz2"))[-1]
    caida_date = caida.name.split(".")[0]
    nro = i / "nro-delegated-stats"
    inputs = {
        "ris_as_of": ris["as_of"], "rpki_as_of": aspas_doc["as_of"],
        "aspa_history_as_of": history["as_of"] if history else None,
        "caida_file": f"{caida_date}.as-rel2",
        "caida_citation": hygiene.CAIDA_CITATION.format(date=f"{caida_date[:4]}-{caida_date[4:6]}"),
        "nro_stats_line": nro.open().readline().strip(),
        "feeds": [s["name"] for s in ris["sources"]],
    }
    delegations = hygiene.read_delegations(nro)

    # --- hygiene
    prev_h = _read_gz(args.previous / "hygiene.json.gz")
    hyg = hygiene.build(aspas_doc, history, paths, hygiene.Relations.read(caida), delegations, prev_h, inputs)
    now = hyg["generated_at"]

    # --- alerts (diff against the previous run's alerts.json)
    prev_a_path = args.previous / "alerts.json"
    prev_a = json.loads(prev_a_path.read_text()) if prev_a_path.exists() else None
    alerts_doc = alerts.build(hyg, prev_a)

    # --- invalid pairs
    aspa_sets = {int(a["customer_asn"]): set(a["providers"]) for a in aspas_doc["aspas"]}
    pairs, verdicts = invalid_pairs.compute(paths, aspa_sets)
    prev_p = _read_gz(args.previous / "invalid_pairs.json.gz")
    first = {(r["customer"], r["provider"], r["side"]): r["first_observed"]
             for r in (prev_p or {}).get("invalid_pairs", []) if "side" in r}
    prow = invalid_pairs.rows(pairs, delegations, first, now)
    by_rir, by_cc = Counter(r["customer_rir"] for r in prow), Counter(r["customer_cc"] for r in prow)
    inv = {
        "schema_version": SCHEMA_VERSION, "generated_at": now, "as_of": inputs["ris_as_of"], "inputs": inputs,
        "feeds_total": len(paths),
        "counts": {"pairs": len(prow), "paths_verified": sum(verdicts.values()), "path_verdicts": verdicts,
                   "invalid_pairs_by_rir": dict(sorted(by_rir.items())), "invalid_pairs_by_cc": dict(sorted(by_cc.items()))},
        "invalid_pairs": prow,
    }
    det = invalid_pairs.details(pairs, routes_files, feed_names, side="origin", paths_files=paths, aspas=aspa_sets)
    bad_prefixes = sum(1 for d in det.values() for s, i in d["prefixes"].values() if not 1 <= i <= s)
    mismatched = [k for k, r in ((f"{r['customer']}-{r['provider']}", r) for r in prow if r["side"] == "origin")
                  if len(det[k]["paths"]) != r["invalid_paths"] or len(det[k]["routes"]) != r["routes"]]
    details_doc = {"schema_version": SCHEMA_VERSION, "generated_at": now, "as_of": inputs["ris_as_of"],
                   "side": "origin", "pairs": det}

    args.out.mkdir(parents=True, exist_ok=True)
    files = {}
    for key, name, doc in (("hygiene", "hygiene.json.gz", hyg), ("invalid_pairs", "invalid_pairs.json.gz", inv),
                           ("invalid_pair_details", "invalid_pair_details.json.gz", details_doc)):
        _write_gz(doc, args.out / name)
        files[key] = {"asset": name, "bytes": (args.out / name).stat().st_size, "sha256": _sha256(args.out / name)}
    (args.out / "alerts.json").write_text(json.dumps(alerts_doc, separators=(",", ":")) + "\n")
    files["alerts"] = {"asset": "alerts.json", "bytes": (args.out / "alerts.json").stat().st_size,
                       "sha256": _sha256(args.out / "alerts.json")}
    manifest = {"schema_version": SCHEMA_VERSION, "generated_at": now, "as_of": inputs["ris_as_of"],
                "inputs": inputs,
                "counts": {"asns": hyg["counts"]["asns"], "by_group": hyg["counts"]["by_group"],
                           "by_evidence": hyg["counts"]["by_evidence"], "invalid_pairs": len(prow),
                           "path_verdicts": verdicts, "invalid_pair_details_mismatched": len(mismatched),
                           "invalid_pair_details_bad_prefix_counts": bad_prefixes,
                           "alerts": {**alerts_doc["counts"], **{k: alerts_doc["run"][k] for k in
                                                                 ("waiting", "feeds_changed", "unusual")}}},
                "files": files}
    for d in (args.out, args.latest):
        d.mkdir(parents=True, exist_ok=True)
        (d / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n")
    print(json.dumps(manifest["counts"], indent=1))
    print("apnic hygiene:", dict(Counter(r["group"] for r in hyg["asns"] if r["rir"] == "apnic")))
    print("top invalid pairs:", [(r["customer"], r["provider"], r["side"], r["invalid_paths"]) for r in prow[:8]])
    print("alerts:", json.dumps(manifest["counts"]["alerts"]),
          [(e["type"], e["customer"], e["provider"], e.get("reason")) for e in alerts_doc["events"]
           if e["at"] == alerts_doc["generated_at"]][:10])
    print("pairs by side:", dict(Counter(r["side"] for r in prow)))
    print(f"details: {len(det)} origin pairs, {sum(len(d['routes']) for d in det.values()):,} routes, "
          f"{(args.out / 'invalid_pair_details.json.gz').stat().st_size:,} bytes gzipped; mismatched {mismatched[:5]}")


if __name__ == "__main__":
    main()
