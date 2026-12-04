"""ASPA alerts: an upstream that CAIDA calls a provider is seen in our feeds but the ASPA does not list it.

  (run by pipeline.validation.run after hygiene; reads the previous run's alerts.json, writes the new one)

A finding is a (customer, provider) pair from hygiene.json.gz where
  - the customer has an ASPA (an AS0-only ASPA counts too: it says "no providers at all"),
  - the provider was seen as the customer's upstream with CAIDA relationship "provider",
  - the ASPA does not list it, and the hop's evidence is strong or partial (weak = too few feeds to confirm).

Noise control (from 72 hourly runs, 2026-12-01..04: half the raw changes were a hop moving between partial and weak):
  - A finding OPENS after it qualifies in OPEN_RUNS runs in a row.
  - It CLEARS only after a clear reason holds in CLEAR_RUNS runs in a row: the provider was added to the ASPA
    (added_to_aspa), the hop is no longer seen at all (not_seen), CAIDA no longer calls it a provider
    (not_provider) or the ASPA is gone (aspa_gone). Dropping to weak evidence does not clear it: it stays open,
    marked fading.
  - A run whose feed list changed (feeds added or removed shift the evidence thresholds) opens nothing new and only
    clears for added_to_aspa / aspa_gone; other counters are held.
  - At most MAX_EVENTS opens and MAX_EVENTS clears are written per run; the rest wait for the next run (unusual=true).
  - A rerun on the same routing and RPKI data changes nothing.
  - The first run (no previous alerts.json) loads today's findings as open without events, so launch is quiet.
"""
from __future__ import annotations

from datetime import datetime, timedelta

SCHEMA_VERSION = 1
OPEN_RUNS = 2
CLEAR_RUNS = 2
MAX_EVENTS = 50
KEEP_DAYS = 30
COUNTED = ("strong", "partial")
QUICK_CLEARS = ("added_to_aspa", "aspa_gone")   # not caused by our feeds, so allowed in a run whose feeds changed


def _key(c: int, p: int) -> str:
    return f"{c}-{p}"


def findings(hyg: dict) -> dict[str, dict]:
    """Qualifying findings of one hygiene run → {"c-p": details}."""
    out = {}
    for e in hyg["asns"]:
        for o in e["observed"]:
            if o["rel"] == "provider" and not o["declared"] and o["evidence"] in COUNTED:
                out[_key(e["asn"], o["asn"])] = _details(e, o)
    return out


def _details(e: dict, o: dict) -> dict:
    return {"customer": e["asn"], "provider": o["asn"], "evidence": o["evidence"], "feeds": o["feeds"],
            "share": o["share"], "routes": o["routes"], "as0": e["group"] == "as0", "rir": e["rir"], "cc": e["cc"],
            "first_observed": o["first_observed"]}


def clear_reason(hyg_by_asn: dict[int, dict], c: int, p: int) -> str | None:
    """Why an open finding no longer holds (None: it still holds, perhaps with weak evidence)."""
    e = hyg_by_asn.get(c)
    if e is None:
        return "aspa_gone"
    if any(d["asn"] == p for d in e["declared"]):
        return "added_to_aspa"
    o = next((o for o in e["observed"] if o["asn"] == p), None)
    if o is None:
        return "not_seen"
    if o["rel"] != "provider":
        return "not_provider"
    return None


def _run_key(hyg: dict) -> str:
    i = hyg.get("inputs", {})
    return f"{i.get('ris_as_of')}|{i.get('rpki_as_of')}"


def _event(kind: str, f: dict, now: str, as_of: str, feeds_total: int, **extra) -> dict:
    stamp = datetime.fromisoformat(as_of).strftime("%Y%m%d%H%M")
    ev = {"id": f"{f['customer']}-{f['provider']}-{kind}-{stamp}", "type": kind, "at": now, "as_of": as_of,
          "customer": f["customer"], "provider": f["provider"], "evidence": f["evidence"], "feeds": f["feeds"],
          "feeds_total": feeds_total, "share": f["share"], "as0": f["as0"], "rir": f["rir"], "cc": f["cc"]}
    ev.update(extra)
    return ev


def build(hyg: dict, previous: dict | None) -> dict:
    now, as_of, feeds = hyg["generated_at"], hyg["as_of"], hyg.get("inputs", {}).get("feeds", [])
    total = hyg["feeds_total"]
    run_key = _run_key(hyg)
    cand = findings(hyg)
    by_asn = {e["asn"]: e for e in hyg["asns"]}

    if previous and previous.get("schema_version") == SCHEMA_VERSION and previous.get("run_key") == run_key:
        return previous   # same routing and RPKI data as last time: nothing new to see

    doc = {"schema_version": SCHEMA_VERSION, "generated_at": now, "as_of": as_of, "run_key": run_key,
           "feeds": feeds, "feeds_total": total,
           "rules": {"counted_evidence": list(COUNTED), "open_runs": OPEN_RUNS, "clear_runs": CLEAR_RUNS,
                     "max_events_per_run": MAX_EVENTS, "keep_days": KEEP_DAYS}}

    if not previous or previous.get("schema_version") != SCHEMA_VERSION:
        doc["seeded_at"] = now
        doc["open"] = sorted(({**{k: v for k, v in f.items() if k != "first_observed"},
                               "since": f["first_observed"], "fading": False, "seeded": True}
                              for f in cand.values()), key=lambda r: (r["customer"], r["provider"]))
        doc["pending"] = {}
        doc["events"] = []
        doc["run"] = {"opened": 0, "cleared": 0, "waiting": 0, "feeds_changed": False, "unusual": False}
        doc["counts"] = _counts(doc)
        return doc

    doc["seeded_at"] = previous.get("seeded_at")
    feeds_changed = bool(previous.get("feeds")) and previous["feeds"] != feeds
    prev_open = {_key(r["customer"], r["provider"]): r for r in previous.get("open", [])}
    prev_pending = previous.get("pending", {})
    pending: dict[str, int] = {}
    to_open, to_clear = [], []

    # open findings: still holding (refresh numbers) or on the way out
    still_open = {}
    for k, r in prev_open.items():
        reason = clear_reason(by_asn, r["customer"], r["provider"])
        if reason is None:
            e = by_asn[r["customer"]]
            o = next(o for o in e["observed"] if o["asn"] == r["provider"])
            d = _details(e, o)
            still_open[k] = {**{x: y for x, y in d.items() if x != "first_observed"}, "since": r["since"],
                             "fading": o["evidence"] not in COUNTED, **({"seeded": True} if r.get("seeded") else {})}
            continue
        if feeds_changed and reason not in QUICK_CLEARS:
            still_open[k] = r
            if k in prev_pending:
                pending[k] = prev_pending[k]
            continue
        n = prev_pending.get(k, 0) + 1
        still_open[k] = r
        if n >= CLEAR_RUNS:
            to_clear.append((k, reason))
        pending[k] = n

    # new candidates
    for k, f in cand.items():
        if k in prev_open:
            continue
        if feeds_changed:
            if k in prev_pending:
                pending[k] = prev_pending[k]
            continue
        n = prev_pending.get(k, 0) + 1
        pending[k] = n
        if n >= OPEN_RUNS:
            to_open.append(k)

    unusual = len(to_open) > MAX_EVENTS or len(to_clear) > MAX_EVENTS
    to_open = sorted(to_open, key=lambda k: (-cand[k]["routes"], k))[:MAX_EVENTS]
    to_clear = sorted(to_clear)[:MAX_EVENTS]
    events = []
    for k in to_open:
        f = cand[k]
        still_open[k] = {**{x: y for x, y in f.items() if x != "first_observed"}, "since": now, "fading": False}
        pending.pop(k)
        events.append(_event("opened", f, now, as_of, total, first_observed=f["first_observed"]))
    for k, reason in to_clear:
        r = still_open.pop(k)
        pending.pop(k)
        events.append(_event("cleared", r, now, as_of, total, reason=reason, since=r["since"]))

    cutoff = datetime.fromisoformat(now) - timedelta(days=KEEP_DAYS)
    old = [e for e in previous.get("events", []) if datetime.fromisoformat(e["at"]) >= cutoff]
    doc["open"] = sorted(still_open.values(), key=lambda r: (r["customer"], r["provider"]))
    doc["pending"] = dict(sorted(pending.items()))
    doc["events"] = events + old
    waiting = sum(1 for k, n in pending.items() if k not in still_open and n >= OPEN_RUNS) + \
        sum(1 for k, n in pending.items() if k in still_open and n >= CLEAR_RUNS)
    doc["run"] = {"opened": len(to_open), "cleared": len(to_clear), "waiting": waiting,
                  "feeds_changed": feeds_changed, "unusual": unusual}
    doc["counts"] = _counts(doc)
    return doc


def _counts(doc: dict) -> dict:
    return {"open": len(doc["open"]), "open_customers": len({r["customer"] for r in doc["open"]}),
            "fading": sum(1 for r in doc["open"] if r["fading"]), "events": len(doc["events"]),
            "opened": doc["run"]["opened"], "cleared": doc["run"]["cleared"]}
