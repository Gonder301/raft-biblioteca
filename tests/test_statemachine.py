import unittest

from kvraft.statemachine import KVStateMachine


class StateMachineTest(unittest.TestCase):
    def setUp(self):
        self.sm = KVStateMachine()

    def test_put_get_delete(self):
        r = self.sm.apply({"op": "put", "key": "a", "value": 1}, 5)
        self.assertTrue(r["ok"])
        self.assertEqual(self.sm.get("a"), {"value": 1, "version": 5})
        self.sm.apply({"op": "delete", "key": "a"}, 6)
        self.assertIsNone(self.sm.get("a"))

    def test_version_is_log_index(self):
        self.sm.apply({"op": "put", "key": "a", "value": 1}, 3)
        self.sm.apply({"op": "put", "key": "a", "value": 2}, 9)
        self.assertEqual(self.sm.get("a")["version"], 9)

    def test_cas(self):
        self.assertTrue(self.sm.apply({"op": "cas", "key": "k", "expected": None, "value": "x"}, 1)["ok"])
        self.assertFalse(self.sm.apply({"op": "cas", "key": "k", "expected": None, "value": "y"}, 2)["ok"])
        self.assertTrue(self.sm.apply({"op": "cas", "key": "k", "expected": "x", "value": "z"}, 3)["ok"])
        self.assertEqual(self.sm.get("k")["value"], "z")

    def test_duplicate_request_applied_once(self):
        cmd = {"op": "cas", "key": "c", "expected": None, "value": 1, "client_id": "A", "seq": 1}
        first = self.sm.apply(cmd, 1)
        second = self.sm.apply(cmd, 2)  # el mismo pedido llega otra vez (reintento)
        self.assertTrue(first["ok"])
        self.assertEqual(first, second)  # misma respuesta, no "falló el CAS"
        self.assertEqual(self.sm.get("c")["version"], 1)

    def test_determinism(self):
        cmds = [{"op": "put", "key": f"k{i % 3}", "value": i} for i in range(20)]
        a, b = KVStateMachine(), KVStateMachine()
        for i, c in enumerate(cmds, 1):
            a.apply(dict(c), i)
            b.apply(dict(c), i)
        self.assertEqual(a.snapshot(), b.snapshot())


if __name__ == "__main__":
    unittest.main()
