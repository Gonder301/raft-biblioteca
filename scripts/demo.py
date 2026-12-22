"""Demostración guiada del clúster en Docker (Windows, Linux o macOS).

Requisitos: Docker Desktop (o Docker Engine) y Python 3.10+ en tu máquina.
Uso, desde la carpeta del proyecto:
    docker compose up --build -d
    python scripts/demo.py            # se detiene en cada paso (Enter para seguir)
    python scripts/demo.py --sin-pausa

Pasos:
  1. Estado del clúster y elección de líder
  2. Servicio de biblioteca: registrar un libro y prestar un ejemplar
  3. Concurrencia: 10 alumnos piden el mismo ejemplar a la vez -> solo 1 lo obtiene
  4. Caída del líder: se elige otro y no se pierde nada
  5. El nodo caído vuelve y se pone al día
  6. Partición de red: el líder aislado no puede escribir (consistencia > disponibilidad)
  7. Prueba de carga
"""

import argparse
import json
import os
import subprocess
import sys
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from kvraft.client import KVClient  # noqa: E402
from kvraft.rpc import http_json  # noqa: E402

NODES = {"n1": "http://localhost:8001", "n2": "http://localhost:8002", "n3": "http://localhost:8003"}
BIBLIO = "http://localhost:8080"
PAUSA = True


def titulo(t):
    print("\n" + "=" * 72 + f"\n  {t}\n" + "=" * 72)


def pausa():
    if PAUSA:
        input("\n[Enter para continuar] ")


def sh(*cmd, check=True):
    print("  $ " + " ".join(cmd))
    r = subprocess.run(cmd, capture_output=True, text=True)
    if check and r.returncode != 0:
        print(r.stderr)
    return r


def estado():
    lider = None
    for nid, url in NODES.items():
        try:
            _, st = http_json("GET", url + "/status", timeout=1)
            marca = "★" if st["role"] == "leader" else " "
            if st["role"] == "leader":
                lider = nid
            print(f"   {marca} {nid}  {st['role']:<9} término={st['term']:<3} líder={str(st['leader']):<5}"
                  f" log={st['log_length']:<4} commit={st['commit_index']:<4} claves={st['keys']}")
        except OSError:
            print(f"     {nid}  CAÍDO")
    return lider


def esperar_lider(excluir=None, timeout=20):
    t0 = time.time()
    while time.time() - t0 < timeout:
        for nid, url in NODES.items():
            if nid == excluir:
                continue
            try:
                _, st = http_json("GET", url + "/status", timeout=1)
                if st["role"] == "leader" and st["last_applied"] == st["commit_index"]:
                    return nid, time.time() - t0
            except OSError:
                pass
        time.sleep(0.1)
    raise SystemExit("No se eligió líder a tiempo")


def j(x):
    return json.dumps(x, ensure_ascii=False)


def red_docker():
    r = subprocess.run(["docker", "inspect", "n1", "--format",
                        "{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}"],
                       capture_output=True, text=True)
    return r.stdout.split()[0]


def main():
    global PAUSA
    ap = argparse.ArgumentParser()
    ap.add_argument("--sin-pausa", action="store_true")
    PAUSA = not ap.parse_args().sin_pausa
    kv = KVClient(list(NODES.values()), timeout=15)

    titulo("1. Estado del clúster: 3 nodos, un líder elegido por mayoría")
    lider, _ = esperar_lider()
    estado()
    print(f"\n   El líder actual es {lider}. Los otros dos son seguidores.")
    pausa()

    titulo("2. Servicio de biblioteca sobre el almacén replicado")
    isbn = f"978-{int(time.time()) % 100000}"
    code, libro = http_json("POST", BIBLIO + "/libros", {"isbn": isbn, "titulo":
                            "Sistemas Distribuidos: Conceptos y Diseño", "autor": "Coulouris",
                            "ejemplares": 2}, timeout=15)
    print(f"   POST /libros -> {code} {j(libro)}")
    e1, e2 = libro["ejemplares"]
    code, r = http_json("POST", BIBLIO + "/prestamos", {"ejemplar": e1, "usuario": "andres"},
                        timeout=15)
    print(f"   POST /prestamos ({e1}, andres) -> {code} {j(r)}")
    print("\n   El mismo dato, leído directamente en cada nodo (lectura local):")
    time.sleep(0.5)
    for nid, url in NODES.items():
        _, r = http_json("GET", url + f"/kv/ejemplar:{e1}?consistency=stale")
        print(f"     {nid}: {j(r.get('value'))} (versión {r.get('version')})")
    pausa()

    titulo("3. Concurrencia: 10 alumnos piden el ejemplar libre AL MISMO TIEMPO")
    resultados, lock = [], threading.Lock()

    def pedir(i):
        c, r = http_json("POST", BIBLIO + "/prestamos", {"ejemplar": e2, "usuario": f"alumno{i}"},
                         timeout=20)
        with lock:
            resultados.append((i, c, r))

    ts = [threading.Thread(target=pedir, args=(i,)) for i in range(10)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    for i, c, r in sorted(resultados):
        print(f"   alumno{i}: {c} {r.get('error') or 'PRÉSTAMO CONCEDIDO'}")
    print(f"\n   Concedidos: {sum(c == 201 for _, c, _ in resultados)} (debe ser exactamente 1)")
    pausa()

    titulo("4. Tolerancia a fallos: apagamos el líder de golpe")
    lider, _ = esperar_lider()
    for i in range(10):
        kv.put(f"nota:{i}", 10 + i)
    print(f"   Escribí 10 claves nota:0..9. Ahora: docker kill {lider}")
    sh("docker", "kill", lider)
    t0 = time.time()
    nuevo, _ = esperar_lider(excluir=lider)
    print(f"\n   Nuevo líder: {nuevo}, elegido en {time.time() - t0:.1f} s")
    estado()
    ok = all(kv.get(f"nota:{i}")["value"] == 10 + i for i in range(10))
    print(f"\n   ¿Siguen las 10 claves confirmadas? {'SÍ' if ok else 'NO'}")
    code, r = http_json("POST", BIBLIO + "/devoluciones", {"ejemplar": e1, "usuario": "andres"},
                        timeout=15)
    print(f"   Devolución con el líder nuevo -> {code} {j(r)}")
    pausa()

    titulo(f"5. El nodo {lider} vuelve y se pone al día")
    for i in range(5):
        kv.put(f"mientras_caido:{i}", i)
    print("   Escribí 5 claves mientras estaba caído.")
    sh("docker", "start", lider)
    time.sleep(4)
    estado()
    _, r = http_json("GET", NODES[lider] + "/kv/mientras_caido:4?consistency=stale")
    print(f"\n   Lectura local en {lider}: mientras_caido:4 = {r.get('value')}"
          " (lo recibió del líder al volver)")
    pausa()

    titulo("6. Partición de red (teorema CAP): aislamos al líder")
    lider, _ = esperar_lider()
    red = red_docker()
    sh("docker", "network", "disconnect", red, lider)
    print(f"\n   {lider} quedó solo (minoría). Intento escribir en él desde dentro del contenedor:")
    code = ("import urllib.request,json;"
            "req=urllib.request.Request('http://localhost:8000/kv/aislado',"
            "data=json.dumps({'value':'no debería quedar'}).encode(),method='PUT');"
            "\ntry:\n  print(urllib.request.urlopen(req,timeout=6).read().decode())"
            "\nexcept Exception as e:\n  print('RECHAZADO:', e, e.read().decode() if hasattr(e,'read') else '')")
    r = subprocess.run(["docker", "exec", lider, "python", "-c", code], capture_output=True, text=True)
    print("   " + (r.stdout.strip() or r.stderr.strip()))
    nuevo, dt = esperar_lider(excluir=lider)
    print(f"\n   La mayoría (2 nodos) eligió a {nuevo} y sigue atendiendo:")
    print("   " + j(kv.put("durante_particion", "sí")))
    sh("docker", "network", "connect", red, lider)
    time.sleep(4)
    print(f"\n   Red restablecida. {lider} vuelve como seguidor y descarta la escritura no confirmada:")
    estado()
    _, r = http_json("GET", NODES[lider] + "/kv/aislado?consistency=stale")
    print(f"   aislado en {lider}: {r.get('error') or r.get('value')}")
    pausa()

    titulo("7. Prueba de carga (8 clientes, 50% lecturas)")
    subprocess.run([sys.executable, os.path.join(ROOT, "cliente", "bench.py"), "--clientes", "8",
                    "--ops", "100"])
    print("\nFin de la demostración.")


if __name__ == "__main__":
    main()
