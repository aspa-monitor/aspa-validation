# aspa-validation

Hourly ASPA checks built from the other aspa-monitor datasets, published as GitHub Releases:
- **ASPA hygiene** (`hygiene.json.gz`): for every ASPA, its declared providers compared with the upstreams seen in BGP.
- **ASPA-invalid pairs** (`invalid_pairs.json.gz`): every path in our feeds verified against ASPA, and the
  customer / provider pairs that make paths Invalid.
- **ASPA alerts** (`alerts.json`): when an observed provider missing from an ASPA appears, and when it clears.

| Repo | Role |
|---|---|
| ris-routing-data | RIS / RouteViews table dumps + updates → routes / paths / adjacency |
| rpki-aspa-data | Validated RPKI: ASPAs (with RIR tags), VRPs, ASPA history |
| **aspa-validation** (this) | Combines both: ASPA hygiene, ASPA-invalid pairs |
| aspa-monitor.github.io | The web portal |

## Getting the data
```
https://github.com/aspa-monitor/aspa-validation/releases/download/latest/manifest.json
https://github.com/aspa-monitor/aspa-validation/releases/download/latest/hygiene.json.gz
https://github.com/aspa-monitor/aspa-validation/releases/download/latest/invalid_pairs.json.gz
https://github.com/aspa-monitor/aspa-validation/releases/download/latest/invalid_pair_details.json.gz
https://github.com/aspa-monitor/aspa-validation/releases/download/latest/alerts.json
```
Each run is also kept as `snapshot-YYYYMMDD-HHMM-IST` (named after the routing snapshot it used) for 7 days.
`manifest.json` lists the inputs, counts and every asset with size and SHA-256, plus `schema_version` (`1`).
`latest/manifest.json` in this repo is the newest copy.

## Inputs
- **Routing:** every feed in ris-routing-data's `latest` release (`<source>_paths.tsv.gz` and `<source>_routes.tsv.gz`, checked against its manifest).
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
| `asn`, `rir`, `cc` | the customer AS (integer), the registry that delegated it (`afrinic`, `apnic`, `arin`, `lacnic`, `ripencc`; NIR ASNs are `apnic` or `lacnic`; `unknown` if not delegated) and its country (ISO 3166 alpha-2, uppercase; `ZZ` if unknown). `counts.by_rir` / `by_cc` use the same values |
| `tas` | RIR trust anchor(s) the ASPA is published under, in the same vocabulary as `rir` (rpki-aspa-data's TAL name `ripe` becomes `ripencc`) |
| `group`, `evidence` | see Method; `evidence` is `null` when nothing is missing. An `as0` ASPA keeps group `as0` even when upstreams are seen; `observed` and `missing` are still filled |
| `declared` | `[{asn, rel, seen}]`, sorted by ASN: ASPA providers, their CAIDA relationship (`as0` for AS0), whether seen as an upstream |
| `observed` | `[{asn, rel, declared, routes, share, feeds, evidence, first_observed}]`, most routes first. sorted by `routes` (most first), then ASN. `routes`: routes (IPv4 + IPv6, summed over feeds) where this neighbour received the route directly from the AS; `share`: `routes` divided by the sum of `routes` over all of the AS's observed neighbours (so: the share of all routes that any neighbour received directly from this AS, over all feeds, including routes it transits for others); `feeds`: feeds that saw the hop; `first_observed`: the first run of this repo that saw the hop (carried forward each hour, so it starts at the first run, 2026-11-28) |
| `missing`, `missing_unknown_rel`, `declared_not_seen` | ASN lists, see Method |
| `origin_routes` | routes the AS originates, over all feeds |
| `aspa` | `{first_seen, last_change, changes}` from rpki-aspa-data's ASPA history (`null` until it is available); back-filled dates are precise to a week |

## invalid_pairs.json.gz
Every unflagged path in every feed is verified with ASPA (draft-ietf-sidrops-aspa-verification, the "downstream"
procedure used for route collector data, as BGPKIT and Cloudflare Radar do; `pipeline/validation/aspapath.py` is a
port of the portal's `aspapath.js`, so both give the same verdicts). Paths are prepend-collapsed; paths with a flag are
not verified. An Invalid path breaks at two places: where the climb from the origin stops and where the climb from the
collector peer stops. Each gives a pair:

| Field | Meaning |
|---|---|
| `customer`, `provider` | `customer`'s ASPA does not list `provider` (integers) |
| `side` | `origin`: the customer **sent** the route to the provider (the climb from the origin stops here; this is "the hop C → P breaks the path"). `peer`: the customer **received** the route from the provider (the climb down from the collector peer stops here). Peer-side pairs are often our own feeds' peers at an ordinary peering link above the real break, so lists of "invalid pairs" should normally use `side == "origin"` |
| `invalid_paths` | distinct AS paths (peer included) Invalid with this pair, over all feeds |
| `routes` | prefix × feed entries with those paths |
| `feeds` | feeds with at least one such path (a pair seen in one feed may be one network's view only) |
| `first_observed` | first run of this repo that saw the pair (IST, carried forward) |
| `customer_cc`, `customer_rir` | the customer's country and registry, same values as in hygiene |

Sorted by `invalid_paths`, then `routes` (both descending). Top level: `counts` with `pairs`, `paths_verified`,
`path_verdicts` (`valid` / `invalid` / `unknown` paths), `invalid_pairs_by_rir`, `invalid_pairs_by_cc`.

## invalid_pair_details.json.gz
The paths and routes behind every `side == "origin"` pair, for the portal's expandable rows:
`{schema_version, generated_at, as_of, side: "origin", pairs: {"<customer>-<provider>": {paths, routes}}}`.
- `paths`: `[{path, routes, feeds}]`, sorted by `routes` (most first). `path` is the prepend-collapsed path as verified
  (collector peer first, origin last); `routes` is prefix × feed entries with it; `feeds` are ris-routing-data source
  names.
- `routes`: `[[prefix, feed, path_index], …]`, every route behind the pair, sorted by `path_index`, then prefix;
  `path_index` points into `paths`.
- `prefixes`: `{prefix: [seen_paths, invalid_paths]}` for every prefix in that pair's `routes`. `seen_paths`: distinct
  verified paths (prepend-collapsed, unflagged) seen for exactly this prefix over all feeds; `invalid_paths`: how
  many of them are ASPA Invalid for any reason, not only because of this pair (so `1 <= invalid_paths <= seen_paths`;
  `manifest.json` `counts.invalid_pair_details_bad_prefix_counts` must be 0).
- The same pairs and numbers as `invalid_pairs.json.gz`: `len(paths) == invalid_paths` and `len(routes) == routes`
  (`manifest.json` `counts.invalid_pair_details_mismatched` must be 0).
The prefixes come from each feed's `<source>_routes.tsv.gz`, so a run also downloads those.

## alerts.json
Plain JSON, times in IST. Each run compares this hour's hygiene with the previous run's `alerts.json`
(`pipeline/validation/alerts.py`). A **finding** is a customer / provider pair where the customer has an ASPA (an
AS0-only ASPA too: it says "no providers at all"), the provider is an observed upstream that CAIDA labels `provider`,
the ASPA does not list it, and the hop's evidence is `strong` or `partial`.
- **Opens** after it qualifies in 2 runs in a row. **Clears** after a clear reason holds in 2 runs in a row:
  `added_to_aspa`, `not_seen` (the hop is gone), `not_provider` (CAIDA's label changed) or `aspa_gone`. Dropping to
  weak evidence does not clear it; it stays open with `fading: true`. One event when it opens, one when it clears.
- A run whose feed list changed opens nothing (evidence shares shift) and only clears for `added_to_aspa` /
  `aspa_gone`. At most 50 opens and 50 clears per run; the rest wait (`run.unusual`). A rerun on the same routing and
  RPKI data (`run_key`) changes nothing. The first run loads the findings open at that time without events
  (`seeded_at`; those open entries have `seeded: true` and `since` = the hop's `first_observed`).
- If the latest release has an `alerts.json` but the run can't download it, the run fails instead of starting over.

| Field | Meaning |
|---|---|
| `open` | `[{customer, provider, evidence, feeds, share, routes, as0, rir, cc, since, fading}]`: findings open now (`since`: when the alert opened) |
| `events` | newest first, last 30 days: `{id, type ("opened" / "cleared"), at (run time), as_of (routing data), customer, provider, evidence, feeds, feeds_total, share, as0, rir, cc}`, plus `first_observed` (opened) or `reason` and `since` (cleared). `id` is stable: `<customer>-<provider>-<type>-<YYYYMMDDHHMM of as_of>` |
| `pending` | `{"<customer>-<provider>": runs}`: counters of findings on their way to opening or clearing (internal state) |
| `run`, `counts` | this run's `opened`, `cleared`, `waiting`, `feeds_changed`, `unusual`; totals `open`, `open_customers`, `fading`, `events` (also in `manifest.json` `counts.alerts`) |
| `rules`, `feeds`, `feeds_total`, `run_key`, `seeded_at` | the thresholds used, the feed list, and the state keys above |

The portal turns this into the `/alerts/` page and Atom feeds (one per AS with an ASPA). Nothing about subscribers is
stored in this project.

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
`first_observed` (and each pair's) and the previous `alerts.json`, computes the results (`python -m pipeline.validation.run`, about 15 s),
publishes the releases and commits `latest/manifest.json`.

## Running locally
Python 3.11+, standard library only.
```
python -m pipeline.validation.fetch --inputs inputs --caida-cache caida
python -m pipeline.validation.run --inputs inputs --previous prev --out dist --latest latest
python -m unittest discover -s tests -t .
```
