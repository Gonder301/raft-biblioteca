"""Cliente de línea de comandos.

Ejemplos:
  python cliente/kvcli.py estado
  python cliente/kvcli.py put saludo "hola"
  python cliente/kvcli.py get saludo
  python cliente/kvcli.py get saludo --stale --nodo http://localhost:8002
  python cliente/kvcli.py cas saludo '"hola"' '"chau"'
  python cliente/kvcli.py del saludo
  python cliente/kvcli.py todo
Los valores se interpretan como JSON si se puede (42, true, {"a":1}); si no, como texto.
"""

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from kvraft.client import KVClient, KVError  # noqa: E402
from kvraft.rpc import http_json  # noqa: E402

DEFAULT_NODES = os.environ.get("KV_NODES",
                               "http://localhost:8001,http://localhost:8002,http://localhost:8003")


def parse_value(text):
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return text


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--nodos", default=DEFAULT_NODES, help="URLs separadas por comas")
    p.add_argument("--nodo", help="usar solo este nodo (sin reintentos en otros)")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("estado")
    sub.add_parser("todo")
    g = sub.add_parser("get"); g.add_argument("clave"); g.add_argument("--stale", action="store_true")
    s = sub.add_parser("put"); s.add_argument("clave"); s.add_argument("valor")
    d = sub.add_parser("del"); d.add_argument("clave")
    c = sub.add_parser("cas"); c.add_argument("clave"); c.add_argument("esperado"); c.add_argument("valor")
    a = p.parse_args()

    nodes = [a.nodo] if a.nodo else a.nodos.split(",")
    if a.cmd == "estado":
        for n in nodes:
            try:
                _, st = http_json("GET", n + "/status", timeout=1)
                marca = "★" if st["role"] == "leader" else " "
                print(f"{marca} {st['id']:<3} {st['role']:<9} término={st['term']:<3} "
                      f"líder={st['leader']}  log={st['log_length']}  commit={st['commit_index']}  "
                      f"claves={st['keys']}  {n}")
            except OSError:
                print(f"  ?   CAÍDO / sin respuesta  {n}")
        return

    cli = KVClient(nodes, timeout=8)
    try:
        if a.cmd == "get":
            r = cli.get(a.clave, stale=a.stale)
            print(json.dumps(r, ensure_ascii=False) if r else "(no existe)")
        elif a.cmd == "put":
            print(json.dumps(cli.put(a.clave, parse_value(a.valor)), ensure_ascii=False))
        elif a.cmd == "del":
            print(json.dumps(cli.delete(a.clave), ensure_ascii=False))
        elif a.cmd == "cas":
            print(json.dumps(cli.cas(a.clave, parse_value(a.esperado), parse_value(a.valor)),
                             ensure_ascii=False))
        elif a.cmd == "todo":
            print(json.dumps(cli.all(), ensure_ascii=False, indent=2))
    except KVError as e:
        print(f"ERROR: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
