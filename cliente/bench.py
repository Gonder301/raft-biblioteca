"""Prueba de carga: varios clientes concurrentes haciendo lecturas y escrituras.

  python cliente/bench.py --clientes 8 --ops 300 --lecturas 0.5

Mide rendimiento (operaciones por segundo) y latencias (p50, p95, p99).
Opcional: --tumbar-lider N  -> tras N segundos pide al usuario matar el líder
(o lo hace el script de demo) para ver el efecto en la latencia.
"""

import argparse
import os
import random
import statistics
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from kvraft.client import KVClient, KVError  # noqa: E402


def percentil(xs, p):
    if not xs:
        return float("nan")
    xs = sorted(xs)
    k = min(len(xs) - 1, int(round(p / 100 * (len(xs) - 1))))
    return xs[k]


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--nodos", default=os.environ.get(
        "KV_NODES", "http://localhost:8001,http://localhost:8002,http://localhost:8003"))
    p.add_argument("--clientes", type=int, default=8)
    p.add_argument("--ops", type=int, default=200, help="operaciones por cliente")
    p.add_argument("--lecturas", type=float, default=0.5, help="proporción de lecturas (0-1)")
    p.add_argument("--claves", type=int, default=50)
    a = p.parse_args()
    nodes = a.nodos.split(",")

    lat_w, lat_r, errores, lock = [], [], [], threading.Lock()

    def trabajador(wid):
        cli = KVClient(nodes, timeout=10)
        rnd = random.Random(wid)
        for i in range(a.ops):
            key = f"bench:{rnd.randrange(a.claves)}"
            t0 = time.perf_counter()
            try:
                if rnd.random() < a.lecturas:
                    cli.get(key)
                    dt = time.perf_counter() - t0
                    with lock:
                        lat_r.append(dt)
                else:
                    cli.put(key, {"cliente": wid, "i": i})
                    dt = time.perf_counter() - t0
                    with lock:
                        lat_w.append(dt)
            except KVError as e:
                with lock:
                    errores.append(str(e))

    t0 = time.perf_counter()
    ts = [threading.Thread(target=trabajador, args=(w,)) for w in range(a.clientes)]
    for t in ts:
        t.start()
    for t in ts:
        t.join()
    total = time.perf_counter() - t0
    n = len(lat_w) + len(lat_r)

    ms = lambda x: f"{x * 1000:7.1f} ms"  # noqa: E731
    print(f"Clientes: {a.clientes}  Ops/cliente: {a.ops}  Lecturas: {a.lecturas:.0%}")
    print(f"Operaciones correctas: {n}   errores: {len(errores)}   tiempo: {total:.2f} s")
    print(f"Rendimiento: {n / total:.1f} ops/s")
    for nombre, xs in (("Escrituras", lat_w), ("Lecturas", lat_r)):
        if xs:
            print(f"{nombre:<11} n={len(xs):<5} media={ms(statistics.mean(xs))} "
                  f"p50={ms(percentil(xs, 50))} p95={ms(percentil(xs, 95))} "
                  f"p99={ms(percentil(xs, 99))} máx={ms(max(xs))}")
    if errores:
        print("Primer error:", errores[0])


if __name__ == "__main__":
    main()
