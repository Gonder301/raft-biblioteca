"""Prueba del servicio de biblioteca sobre el clúster replicado."""

import os
import subprocess
import sys
import threading
import time
import unittest

from kvraft.rpc import http_json
from tests.harness import ROOT, LocalCluster, free_port


class BibliotecaTest(unittest.TestCase):
    def setUp(self):
        self.c = LocalCluster(3).start()
        self.port = free_port()
        env = {**os.environ, "PORT": str(self.port), "PYTHONPATH": ROOT, "LOG_LEVEL": "WARNING",
               "KV_NODES": ",".join(self.c.urls.values())}
        self.app = subprocess.Popen([sys.executable, "biblioteca/app.py"], cwd=ROOT, env=env,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.url = f"http://127.0.0.1:{self.port}"
        for _ in range(100):
            try:
                if http_json("GET", self.url + "/salud")[0] == 200:
                    break
            except OSError:
                time.sleep(0.05)

    def tearDown(self):
        self.app.kill()
        self.app.wait()
        self.c.stop()

    def test_flujo_de_prestamo_y_concurrencia(self):
        code, libro = http_json("POST", self.url + "/libros",
                                {"isbn": "978-0132143011", "titulo": "Distributed Systems",
                                 "autor": "Coulouris et al.", "ejemplares": 1}, timeout=10)
        self.assertEqual(code, 201)
        eid = libro["ejemplares"][0]

        # 10 estudiantes piden el único ejemplar al mismo tiempo.
        codes, lock = [], threading.Lock()

        def pedir(i):
            code, _ = http_json("POST", self.url + "/prestamos",
                                {"ejemplar": eid, "usuario": f"alumno{i}"}, timeout=15)
            with lock:
                codes.append(code)

        ts = [threading.Thread(target=pedir, args=(i,)) for i in range(10)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        self.assertEqual(codes.count(201), 1, codes)
        self.assertEqual(codes.count(409), 9, codes)

        _, e = http_json("GET", self.url + f"/ejemplares/{eid}")
        ganador = e["usuario"]
        code, _ = http_json("POST", self.url + "/devoluciones", {"ejemplar": eid, "usuario": "otro"})
        self.assertEqual(code, 409)
        code, _ = http_json("POST", self.url + "/devoluciones", {"ejemplar": eid, "usuario": ganador})
        self.assertEqual(code, 200)

    def test_sigue_funcionando_si_cae_el_lider(self):
        http_json("POST", self.url + "/libros", {"isbn": "111", "titulo": "Raft",
                                                 "ejemplares": 2}, timeout=10)
        self.c.kill_node(self.c.leader())
        code, r = http_json("POST", self.url + "/prestamos",
                            {"ejemplar": "111-1", "usuario": "andres"}, timeout=15)
        self.assertEqual(code, 201, r)
        _, libro = http_json("GET", self.url + "/libros/111", timeout=10)
        self.assertEqual(libro["estado_ejemplares"]["111-1"]["estado"], "prestado")
        self.assertEqual(libro["estado_ejemplares"]["111-2"]["estado"], "disponible")


if __name__ == "__main__":
    unittest.main()
