# aspa-validation

Hourly ASPA checks built from the other aspa-monitor datasets, published as GitHub Releases. The first output is
**ASPA hygiene**: for every ASPA, its declared providers compared with the upstreams seen in BGP.

| Repo | Role |
|---|---|
| ris-routing-data | RIS / RouteViews table dumps + updates → routes / paths / adjacency |
| rpki-aspa-data | Validated RPKI: ASPAs (with RIR tags), VRPs, ASPA history |
| **aspa-validation** (this) | Combines both: ASPA hygiene (more checks later) |
| aspa-monitor.github.io | The web portal |

## Getting the data
```
https://github.com/aspa-monitor/aspa-validation/releases/download/latest/manifest.json
https://github.com/aspa-monitor/aspa-validation/releases/download/latest/hygiene.json.gz
```
Each run is also kept as `snapshot-YYYYMMDD-HHMM-IST` (named after the routing snapshot it used) for 7 days.
`manifest.json` lists the inputs, counts and every asset with size and SHA-256, plus `schema_version` (`1`).
`latest/manifest.json` in this repo is the newest copy.

## Inputs
- **Routing:** every feed in ris-routing-data's `latest` release (`<source>_paths.tsv.gz`, checked against its manifest).
- **ASPAs:** rpki-aspa-data's `aspas.json`, and `aspa-history.json.gz` for each ASPA's age.
- **AS relationships:** CAIDA serial-2 `as-rel2`, the newest monthly file available. Cite as:
  The CAIDA AS Relationships Dataset, <month used>, https://www.caida.org/catalog/datasets/as-relationships/
  (CAIDA's [Acceptable Use Agreement](https://www.caida.org/about/legal/aua/public_aua/) applies; the raw file is not
  republished here, only the relationship label of each observed hop).
- **Registry and country of each ASN:** the NRO combined delegation stats.

## Method
- In an AS path `A B C` (collector side first, origin last), `B` received the route directly from `C`. For each hop
  the AS on the right is the customer side, and the AS on its left is an **observed upstream**. Paths with any flag
  (AS_SET, loop, private or reserved ASN, …) are skipped.
- CAIDA labels each observed upstream from the AS's point of view: `provider`, `peer`, `customer` or `unknown`.
- `missing`: observed providers that the ASPA does not list. `declared_not_seen`: ASPA providers never seen as an
  upstream. Undeclared upstreams with an `unknown` relationship are listed in `missing_unknown_rel` and do not change
  the group.
- Groups: `as0` (ASPA lists only AS0), `not_visible` (no upstream seen), `under_and_over`, `under_declared`,
  `over_declared_only`, `match`.
- **Evidence** of a hop is the share of feeds that saw it: `strong` (at least 2/3 of the feeds; 10+ of 15), `partial`
  (at least 1/4; 4–9 of 15), `weak` (below; 1–3 of 15). An AS's `evidence` is the strongest among its missing
  providers. **Weak cases cannot be confirmed** and should be shown apart from the others.

## hygiene.json.gz
Gzip JSON, times in IST (`+05:30`). Top level: `schema_version`, `generated_at`, `as_of` (routing data time),
`inputs`, `feeds_total`, `evidence_thresholds`, `counts` (`by_group`, `by_evidence`, `by_rir`, `by_cc`) and `asns`,
sorted by ASN. Each entry:

| Field | Meaning |
|---|---|
| `asn`, `rir`, `cc` | the customer AS, the registry that delegated it (`afrinic`, `apnic`, `arin`, `lacnic`, `ripencc`; NIR ASNs are `apnic` or `lacnic`) and its country |
| `tas` | RIR trust anchor(s) of the ASPA, from rpki-aspa-data |
| `group`, `evidence` | see Method; `evidence` is `null` when nothing is missing |
| `declared` | `[{asn, rel, seen}]`: ASPA providers, their CAIDA relationship, whether seen as an upstream |
| `observed` | `[{asn, rel, declared, routes, share, feeds, evidence, first_observed}]`, most routes first. `routes`: routes (IPv4 + IPv6, summed over feeds) where this neighbour received the route directly from the AS; `share`: of all the AS's observed routes; `feeds`: feeds that saw the hop; `first_observed`: the first run of this repo that saw the hop (carried forward each hour, so it starts at the first run, 2026-11-28) |
| `missing`, `missing_unknown_rel`, `declared_not_seen` | ASN lists, see Method |
| `origin_routes` | routes the AS originates, over all feeds |
| `aspa` | `{first_seen, last_change, changes}` from rpki-aspa-data's ASPA history (`null` until it is available); back-filled dates are precise to a week |

## Caveats
- **Collector visibility:** we see only the paths our feeds receive. An upstream that carries a network's traffic but is
  not on a path towards any feed is invisible here, and a hop seen in only one or two feeds may be a backup or a
  regional link.
- **CAIDA inference:** the provider / peer labels are inferred, and can be wrong, e.g. large domestic networks that
  peer may be labelled as providers. Every hop therefore also carries its share of routes and its feed count.
- **ASPA allows extra providers:** `over_declared_only` usually means backup providers or ones not visible from our
  feeds, not an error.
- An entry here describes data, not intent: "observed on <date> via AS Y, not in ASPA" means exactly that.

## How a run works (hourly, `:20` IST)
The aspa-scheduler Worker starts `validation.yml` at `:20` IST (after ris-routing-data at `:50` and rpki-aspa-data at
`:00`); the workflow's own GitHub cron (`50 * * * *` UTC) is a backup. It runs the tests, fetches the inputs
(`python -m pipeline.validation.fetch`), downloads the previous `hygiene.json.gz` to keep each hop's
`first_observed`, computes the result (`python -m pipeline.validation.hygiene`), publishes the releases and commits
`latest/manifest.json`.

## Running locally
Python 3.11+, standard library only.
```
python -m pipeline.validation.fetch --inputs inputs --caida-cache caida
python -m pipeline.validation.hygiene --inputs inputs --out dist --latest latest
python -m unittest discover -s tests -t .
```
