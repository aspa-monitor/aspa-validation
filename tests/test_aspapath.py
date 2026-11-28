import unittest

from pipeline.validation.aspapath import hop, verify

# Paths are written peer first, origin last, as in ris-routing-data.


class TestVerify(unittest.TestCase):
    def test_hop(self):
        a = {1: {2}}
        self.assertEqual((hop(a, 1, 2), hop(a, 1, 3), hop(a, 9, 1)), ("P", "N", "U"))

    def test_short_paths_valid(self):
        self.assertEqual(verify({}, [5]), ("valid", []))
        self.assertEqual(verify({5: {7}}, [6, 5]), ("valid", []))

    def test_climb_then_descend_valid(self):
        # origin 1 -> provider 2 -> provider 3 (top) -> customer 4 -> customer 5 = peer
        a = {1: {2}, 2: {3}, 4: {3}, 5: {4}}
        self.assertEqual(verify(a, [5, 4, 3, 2, 1]), ("valid", []))

    def test_one_peering_link_at_top_valid(self):
        # 1 -> 2 (provider), 2 - 3 peering, 3 -> 4 (4 is 3's customer, lists 3)
        a = {1: {2}, 2: {9}, 3: {8}, 4: {3}}
        self.assertEqual(verify(a, [4, 3, 2, 1]), ("valid", []))

    def test_no_aspas_unknown(self):
        self.assertEqual(verify({}, [4, 3, 2, 1]), ("unknown", []))

    def test_leak_invalid_with_pairs(self):
        # 1's provider is 2; 2 sends to its customer 5; 5 leaks to its other provider 6 (the peer).
        # 2's ASPA does not list 5, and 6's ASPA does not list 5: the valley is proven.
        a = {1: {2}, 2: {9}, 5: {2, 6}, 6: {100}}
        self.assertEqual(verify(a, [6, 5, 2, 1]), ("invalid", [(2, 5, "origin"), (6, 5, "peer")]))

    def test_leak_unknown_when_peer_side_has_no_aspa(self):
        a = {1: {2}, 2: {9}, 5: {2, 6}}
        self.assertEqual(verify(a, [6, 5, 2, 1])[0], "unknown")

    def test_origin_side_break(self):
        # origin 1's ASPA lists only 9, but the route went to 2; 3 (peer) lists 7, not 2
        a = {1: {9}, 3: {7}}
        verdict, pairs = verify(a, [3, 2, 1])
        self.assertEqual(verdict, "invalid")
        self.assertEqual(pairs, [(1, 2, "origin"), (3, 2, "peer")])

    def test_two_breaks_are_never_the_same_link(self):
        # A single link breaking both climbs would need maxUp + maxDown == N, which is a valid (peering) path:
        # 2 and 3 do not list each other, but that one pair at the top is allowed as a peering link.
        a = {1: {2}, 2: {9}, 3: {8}, 4: {3}}
        self.assertEqual(verify(a, [4, 3, 2, 1]), ("valid", []))

if __name__ == "__main__":
    unittest.main()
