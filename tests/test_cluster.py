"""Pruebas de integración: 3 nodos reales (procesos) comunicándose por HTTP."""

import threading
import time
import unittest

from kvraft.client import KVClient, KVError
from kvraft.rpc import http_json
from tests.harness import LocalCluster


class ClusterTest(unittest.TestCase):
    def setUp(self):
        self.c = LocalCluster(3).start()
        self.client = KVClient(list(self.c.urls.values()), timeout=8)

    def tearDown(self):
        self.c.stop()

    # 1 ----------------------------------------------------------------
    def test_single_leader_elected(self):
        leader = self.c.leader()
        sts = [self.c.status(n) for n in self.c.ids]
        self.assertEqual(sum(s["role"] == "leader" for s in sts), 1)
        self.assertTrue(all(s["leader"] == leader for s in sts if s["role"] == "follower"
                            and s["leader"]))

    # 2 ----------------------------------------------------------------
    def test_write_is_replicated_to_all_nodes(self):
        self.client.put("curso", "Sistemas Distribuidos")
        self.c.wait_converged()
        for nid, url in self.c.urls.items():
            code, r = http_json("GET", url + "/kv/curso?consistency=stale")
            self.assertEqual(code, 200, nid)
            self.assertEqual(r["value"], "Sistemas Distribuidos")

    # 3 ----------------------------------------------------------------
    def test_follower_forwards_to_leader(self):
        leader = self.c.leader()
        follower = next(n for n in self.c.ids if n != leader)
        code, r = http_json("PUT", self.c.urls[follower] + "/kv/x", {"value": 42})
        self.assertEqual(code, 200)
        self.assertEqual(r["served_by"], leader)

    # 4 ----------------------------------------------------------------
    def test_leader_crash_new_leader_keeps_committed_data(self):
        for i in range(20):
            self.client.put(f"k{i}", i)
        old = self.c.leader()
        self.c.kill_node(old)
        new = self.c.leader(timeout=10)
        self.assertNotEqual(new, old)
        for i in range(20):
            self.assertEqual(self.client.get(f"k{i}")["value"], i)
        self.client.put("despues", "ok")  # el sistema sigue aceptando escrituras
        self.assertEqual(self.client.get("despues")["value"], "ok")

    # 5 ----------------------------------------------------------------
    def test_restarted_node_catches_up(self):
        leader = self.c.leader()
        victim = next(n for n in self.c.ids if n != leader)
        self.c.kill_node(victim)
        for i in range(30):
            self.client.put(f"mientras{i}", i)
        self.c.start_node(victim)
        self.c.wait_converged()
        code, r = http_json("GET", self.c.urls[victim] + "/kv/mientras29?consistency=stale")
        self.assertEqual((code, r["value"]), (200, 29))

    # 6 ----------------------------------------------------------------
    def test_full_cluster_restart_recovers_from_disk(self):
        self.client.put("persistente", "sí")
        for n in list(self.c.ids):
            self.c.kill_node(n)
        for n in self.c.ids:
            self.c.start_node(n)
        self.c.leader()
        self.assertEqual(self.client.get("persistente")["value"], "sí")

    # 7 ----------------------------------------------------------------
    def test_no_quorum_no_writes(self):
        """Con 2 de 3 nodos caídos no hay mayoría: el sistema elige consistencia (CP)."""
        leader = self.c.leader()
        for n in [n for n in self.c.ids if n != leader]:
            self.c.kill_node(n)
        code, r = http_json("PUT", self.c.urls[leader] + "/kv/z", {"value": 1}, timeout=5)
        self.assertEqual(code, 503)
        code, r = http_json("GET", self.c.urls[leader] + "/kv/z", timeout=5)
        self.assertEqual(code, 503)  # tampoco lee: no puede asegurar que sigue siendo líder

    # 8 ----------------------------------------------------------------
    def test_partitioned_leader_cannot_commit_and_rejoins(self):
        self.client.put("antes", 1)
        old = self.c.leader()
        self.c.isolate(old)
        # El líder aislado (minoría) no logra confirmar nada.
        code, _ = http_json("PUT", self.c.urls[old] + "/kv/fantasma", {"value": "no"}, timeout=5)
        self.assertEqual(code, 503)
        # La mayoría elige un líder nuevo y sigue funcionando.
        majority = [n for n in self.c.ids if n != old]
        new = self.c.leader(among=majority, timeout=10)
        self.assertNotEqual(new, old)
        code, _ = http_json("PUT", self.c.urls[new] + "/kv/durante", {"value": 2})
        self.assertEqual(code, 200)
        # Se restablece la red: el líder viejo baja a seguidor y descarta "fantasma".
        self.c.heal()
        self.c.wait_converged()
        st = self.c.status(old)
        self.assertEqual(st["role"], "follower")
        code, _ = http_json("GET", self.c.urls[old] + "/kv/fantasma?consistency=stale")
        self.assertEqual(code, 404)
        code, r = http_json("GET", self.c.urls[old] + "/kv/durante?consistency=stale")
        self.assertEqual(r["value"], 2)

    # 9 ----------------------------------------------------------------
    def test_concurrent_cas_only_one_wins(self):
        self.client.put("ejemplar:1", "disponible")
        wins, lock = [], threading.Lock()
        urls = list(self.c.urls.values())

        def intento(i):
            cli = KVClient(urls, timeout=8)
            r = cli.cas("ejemplar:1", "disponible", f"prestado:u{i}")
            if r["ok"]:
                with lock:
                    wins.append(i)

        ts = [threading.Thread(target=intento, args=(i,)) for i in range(20)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        self.assertEqual(len(wins), 1)
        self.assertEqual(self.client.get("ejemplar:1")["value"], f"prestado:u{wins[0]}")

    # 10 ---------------------------------------------------------------
    def test_retry_with_same_seq_is_not_duplicated(self):
        leader = self.c.leader()
        body = {"expected": None, "value": "v", "client_id": "cli-x", "seq": 7}
        _, r1 = http_json("POST", self.c.urls[leader] + "/kv/dup/cas", body)
        _, r2 = http_json("POST", self.c.urls[leader] + "/kv/dup/cas", body)
        self.assertTrue(r1["ok"])
        self.assertTrue(r2["ok"])  # la respuesta cacheada, no un fallo del CAS
        self.assertEqual(r1["version"], r2["version"])

    # 11 ---------------------------------------------------------------
    def test_linearizable_read_after_write_from_any_node(self):
        for nid, url in self.c.urls.items():
            http_json("PUT", url + "/kv/rw", {"value": nid})
            for other in self.c.urls.values():
                code, r = http_json("GET", other + "/kv/rw")
                self.assertEqual((code, r["value"]), (200, nid))


if __name__ == "__main__":
    unittest.main()
