"""ASPA-invalid customer / provider pairs seen in our own feeds (ris-routing-data).

Every unflagged path of every feed is verified with pipeline.validation.aspapath (the draft's downstream
procedure, as for collector data). For an Invalid path, each of the two pairs where it breaks is counted, with
customer C = the AS whose ASPA does not list P, and side "origin" (C sent the route to P) or "peer" (C received
the route from P; the climb from the collector peer stops there):
  invalid_paths  distinct AS paths (prepend-collapsed, peer included) Invalid because of this pair, over all feeds
  routes         prefix x feed entries with those paths
  feeds          feeds with at least one such path
Paths with a flag (AS_SET, loop, private or reserved ASN, …) are not verified, as in the hygiene check.
"""
from __future__ import annotations

import gzip
from collections import defaultdict
from pathlib import Path

from pipeline.validation.aspapath import verify


def compute(paths: list[Path], aspas: dict[int, set[int]]) -> tuple[dict, dict]:
    """→ ({(customer, provider, side): {"paths": set, "routes": int, "feeds": set}}, path verdict counts)."""
    pairs: dict[tuple, dict] = defaultdict(lambda: {"paths": set(), "routes": 0, "feeds": set(),
                                                    "per_path": defaultdict(lambda: {"routes": 0, "feeds": set()}),
                                                    "ids": set()})
    verdicts = {"valid": 0, "invalid": 0, "unknown": 0}
    for fi, fn in enumerate(paths):
        with gzip.open(fn, "rt") as f:
            header = f.readline().rstrip("\n").split("\t")
            col = {name: i for i, name in enumerate(header)}
            ip, ifl, i4, i6, iid = col["path"], col["flags"], col["routes_v4"], col["routes_v6"], col["path_id"]
            for line in f:
                p = line.rstrip("\n").split("\t")
                if p[ifl] or not p[ip]:
                    continue
                hops = tuple(int(x) for x in p[ip].split())
                verdict, culprits = verify(aspas, list(hops))
                verdicts[verdict] += 1
                if culprits:
                    n = int(p[i4] or 0) + int(p[i6] or 0)
                    for pair in culprits:
                        e = pairs[pair]
                        e["paths"].add(hops)
                        e["routes"] += n
                        e["feeds"].add(fi)
                        pp = e["per_path"][hops]
                        pp["routes"] += n
                        pp["feeds"].add(fi)
                        e["ids"].add((fi, p[iid], hops))  # to find the prefixes in <feed>_routes.tsv.gz
    return pairs, verdicts


def details(pairs: dict, routes_files: list[Path], feed_names: list[str], side: str = "origin") -> dict:
    """{"<customer>-<provider>": {"paths": [{path, routes, feeds}], "routes": [[prefix, feed, path_index]]}}
    for the pairs of one side. Prefixes come from each feed's routes file (rows whose path_id is an invalid path).
    """
    wanted: dict[int, dict[str, list]] = defaultdict(lambda: defaultdict(list))  # feed → path_id → [(key, hops)]
    out = {}
    for (c, p, sd), e in pairs.items():
        if sd != side:
            continue
        key = f"{c}-{p}"
        order = sorted(e["per_path"].items(), key=lambda kv: (-kv[1]["routes"], kv[0]))
        index = {hops: i for i, (hops, _) in enumerate(order)}
        out[key] = {"paths": [{"path": " ".join(map(str, hops)), "routes": v["routes"],
                               "feeds": [feed_names[f] for f in sorted(v["feeds"])]} for hops, v in order],
                    "routes": [], "_index": index}
        for fi, pid, hops in e["ids"]:
            wanted[fi][pid].append((key, hops))
    for fi, need in wanted.items():
        with gzip.open(routes_files[fi], "rt") as f:
            header = f.readline().rstrip("\n").split("\t")
            col = {name: i for i, name in enumerate(header)}
            ipfx, iid = col["prefix"], col["path_id"]
            for line in f:
                r = line.rstrip("\n").split("\t")
                for key, hops in need.get(r[iid], ()):
                    out[key]["routes"].append([r[ipfx], feed_names[fi], out[key]["_index"][hops]])
    for d in out.values():
        del d["_index"]
        d["routes"].sort(key=lambda x: (x[2], x[0], x[1]))
    return out


def rows(pairs: dict, delegations: dict[int, tuple[str, str]], first_observed: dict[tuple[int, int], str],
         now: str) -> list[dict]:
    out = []
    for (c, p, side), e in pairs.items():
        reg, cc = delegations.get(c, ("unknown", "ZZ"))
        out.append({"customer": c, "provider": p, "side": side, "invalid_paths": len(e["paths"]),
                    "routes": e["routes"], "feeds": len(e["feeds"]),
                    "first_observed": first_observed.get((c, p, side), now), "customer_cc": cc, "customer_rir": reg})
    out.sort(key=lambda r: (-r["invalid_paths"], -r["routes"], r["customer"], r["provider"]))
    return out
