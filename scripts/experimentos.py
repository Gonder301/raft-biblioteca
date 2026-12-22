"""Experimentos para el informe (requiere el clúster de docker compose en marcha).

  python scripts/experimentos.py

A) Rendimiento según el número de clientes concurrentes.
B) Tiempo sin servicio de escritura cuando se apaga el líder (5 repeticiones).
"""

import os
import statistics
import subprocess
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from kvraft.client import KVClient, KVError  # noqa: E402
from kvraft.rpc import http_json  # noqa: E402

NODES = {"n1": "http://localhost:8001", "n2": "http://localhost:8002", "n3": "http://localhost:8003"}


def lider():
    for _ in range(300):
        for nid, url in NODES.items():
            try:
                _, st = http_json("GET", url + "/status", timeout=0.5)
                if st["role"] == "leader" and st["commit_index"] == st["last_applied"]:
                    return nid
            except OSError:
                pass
        time.sleep(0.1)
    raise SystemExit("sin líder")


def rendimiento():
    print("A) Rendimiento (100 operaciones por cliente)")
    print(f"{'clientes':>8} {'lecturas':>9} {'ops/s':>8} {'p50 escr.':>10} {'p95 escr.':>10} {'p50 lect.':>10}")
    for lect in (0.0, 0.5, 0.9):
        for n in (1, 4, 8, 16):
            lw, lr, lock = [], [], threading.Lock()

            def w(i):
                c = KVClient(list(NODES.values()))
                for k in range(100):
                    t0 = time.perf_counter()
                    if (k * 7 + i) % 10 < lect * 10:
                        c.get(f"exp:{k % 20}")
                        with lock:
                            lr.append(time.perf_counter() - t0)
                    else:
                        c.put(f"exp:{k % 20}", k)
                        with lock:
                            lw.append(time.perf_counter() - t0)

            t0 = time.perf_counter()
            ts = [threading.Thread(target=w, args=(i,)) for i in range(n)]
            [t.start() for t in ts]
            [t.join() for t in ts]
            dt = time.perf_counter() - t0
            med = lambda xs: f"{statistics.median(xs) * 1000:8.1f}ms" if xs else "      -   "  # noqa
            p95 = lambda xs: f"{sorted(xs)[int(.95 * (len(xs) - 1))] * 1000:8.1f}ms" if xs else "      -   "  # noqa
            print(f"{n:>8} {lect:>9.0%} {(len(lw) + len(lr)) / dt:>8.1f} {med(lw):>10} {p95(lw):>10} {med(lr):>10}")


def failover(reps=5):
    print("\nB) Caída del líder: tiempo máximo sin poder escribir (escritura cada 50 ms)")
    gaps = []
    for r in range(reps):
        old = lider()
        c = KVClient(list(NODES.values()), timeout=15)
        stop = threading.Event()
        oks = []

        def writer():
            i = 0
            while not stop.is_set():
                try:
                    c.put("failover", i)
                    oks.append(time.perf_counter())
                except KVError:
                    pass
                i += 1
                time.sleep(0.05)

        t = threading.Thread(target=writer)
        t.start()
        time.sleep(1.5)
        subprocess.run(["docker", "kill", old], capture_output=True)
        t_kill = time.perf_counter()
        time.sleep(7)
        stop.set()
        t.join()
        after = [x for x in oks if x > t_kill]
        before = [x for x in oks if x <= t_kill]
        gap = (after[0] - before[-1]) if after and before else float("nan")
        gaps.append(gap)
        new = lider()
        print(f"   repetición {r + 1}: líder {old} apagado -> nuevo líder {new}; "
              f"escrituras detenidas {gap:.2f} s")
        subprocess.run(["docker", "start", old], capture_output=True)
        time.sleep(5)
    print(f"   media {statistics.mean(gaps):.2f} s, mínimo {min(gaps):.2f} s, máximo {max(gaps):.2f} s")


if __name__ == "__main__":
    rendimiento()
    failover()
