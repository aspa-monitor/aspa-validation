"""ASPA path verification (draft-ietf-sidrops-aspa-verification), for routes seen by route collectors.

A Python port of the portal's site/assets/aspapath.js (aspa-monitor.github.io), so the portal and this dataset
give the same verdicts. Collectors receive every peer's full table, so each path is checked as a route received
from a provider (the draft's "downstream" procedure, the view BGPKIT and Cloudflare Radar take for collector
data): from the origin the path may climb through authorised providers, then descend through authorised
providers to the peer. Paths are prepend-collapsed. Paths with an AS_SET are Invalid in the draft; this module
is only given paths without flags.

Invalid pairs: when a path is Invalid, the climb from the origin stops at AS(maxUp) -> AS(maxUp+1) and the climb
from the peer at AS(N-maxDown+1) -> AS(N-maxDown). At the first stop AS(maxUp) sent the route to AS(maxUp+1) but
does not list it in its ASPA (side "origin"); at the second AS(N-maxDown+1) received the route from AS(N-maxDown)
but does not list it (side "peer"). These are the two pairs the portal marks as breaking the path.
"""
from __future__ import annotations

# hop(): "P" Provider+ (x's ASPA lists y), "N" Not Provider+ (x has an ASPA without y), "U" no ASPA from x.


def hop(aspas: dict[int, set[int]], x: int, y: int) -> str:
    p = aspas.get(x)
    if p is None:
        return "U"
    return "P" if y in p else "N"


def verify(aspas: dict[int, set[int]], hops: list[int]) -> tuple[str, list[tuple[int, int, str]]]:
    """hops: peer first, origin last (collapsed). Returns (verdict, breaking pairs).

    A breaking pair is (customer, provider, side): `customer` has an ASPA that does not list `provider`.
    side "origin": where the climb from the origin stops; the customer SENT the route to the provider.
    side "peer": where the climb from the peer stops; the customer RECEIVED the route from the provider.
    The two stops are always different links (the same link at both would make maxUp + maxDown = N: valid).
    """
    seq = hops[::-1]  # the draft's AS(1) = origin ... AS(N) = peer
    n = len(seq)
    if n <= 2:
        return "valid", []

    def ramp(pair, ok) -> int:
        k = 1
        while k < n and ok(pair(k)):
            k += 1
        return k

    def up(k):    # AS(k) -> AS(k+1)
        return hop(aspas, seq[k - 1], seq[k])

    def down(k):  # AS(N-k+1) -> AS(N-k)
        return hop(aspas, seq[n - k], seq[n - k - 1])

    max_up, max_down = ramp(up, lambda h: h != "N"), ramp(down, lambda h: h != "N")
    min_up, min_down = ramp(up, lambda h: h == "P"), ramp(down, lambda h: h == "P")
    if min_up + min_down >= n:          # > n: all authorised; == n: one peering link at the top
        return "valid", []
    if max_up + max_down < n:
        ua, ub = seq[max_up - 1], seq[max_up]                 # ua's ASPA does not list ub
        da, db = seq[n - max_down], seq[n - max_down - 1]     # da's ASPA does not list db
        return "invalid", [(ua, ub, "origin"), (da, db, "peer")]
    return "unknown", []
