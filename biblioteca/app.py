"""Servicio de préstamos de biblioteca sobre el almacén replicado.

Es un microservicio *sin estado*: todos los datos viven en el almacén
clave-valor (kvraft). Por eso se pueden levantar varias copias del servicio
detrás de un balanceador sin coordinarlas entre sí.

Modelo de datos (claves del almacén):
  libro:<isbn>      -> {"isbn", "titulo", "autor", "ejemplares": [ids]}
  ejemplar:<id>     -> {"isbn", "estado": "disponible"}
                    -> {"isbn", "estado": "prestado", "usuario", "desde"}

Control de concurrencia: un préstamo es un compare-and-set sobre la clave
del ejemplar ("si sigue disponible, márcalo prestado"). Raft ordena todas
las operaciones en un único log, así que si dos usuarios piden el mismo
ejemplar a la vez (incluso por nodos distintos), solo uno gana.

API:
  POST /libros        {"isbn", "titulo", "autor", "ejemplares": n}
  GET  /libros/<isbn>
  GET  /ejemplares/<id>
  POST /prestamos     {"ejemplar", "usuario"}   -> 201 o 409
  POST /devoluciones  {"ejemplar", "usuario"}   -> 200 o 409
  GET  /salud
"""

import json
import logging
import os
import sys
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from kvraft.client import KVClient, KVError  # noqa: E402

KV_NODES = [u for u in os.environ.get("KV_NODES", "http://127.0.0.1:8001").split(",") if u]
log = logging.getLogger("biblioteca")


def kv():
    # Un cliente por pedido: cada cliente lleva su propia secuencia de pedidos
    # (client_id, seq) y hace un pedido a la vez.
    return KVClient(KV_NODES, timeout=8)


class Conflict(Exception):
    pass


class NotFound(Exception):
    pass


def registrar_libro(datos):
    isbn = str(datos["isbn"])
    n = int(datos.get("ejemplares", 1))
    ids = [f"{isbn}-{i}" for i in range(1, n + 1)]
    libro = {"isbn": isbn, "titulo": datos.get("titulo", ""), "autor": datos.get("autor", ""),
             "ejemplares": ids}
    c = kv()
    if not c.cas(f"libro:{isbn}", None, libro)["ok"]:
        raise Conflict(f"el libro {isbn} ya está registrado")
    for eid in ids:
        c.put(f"ejemplar:{eid}", {"isbn": isbn, "estado": "disponible"})
    return libro


def consultar_libro(isbn):
    c = kv()
    r = c.get(f"libro:{isbn}")
    if r is None:
        raise NotFound(f"no existe el libro {isbn}")
    libro = r["value"]
    libro["estado_ejemplares"] = {}
    for eid in libro["ejemplares"]:
        e = c.get(f"ejemplar:{eid}")
        libro["estado_ejemplares"][eid] = e["value"] if e else None
    return libro


def consultar_ejemplar(eid):
    r = kv().get(f"ejemplar:{eid}")
    if r is None:
        raise NotFound(f"no existe el ejemplar {eid}")
    return {**r["value"], "version": r["version"]}


def prestar(eid, usuario):
    c = kv()
    r = c.get(f"ejemplar:{eid}")
    if r is None:
        raise NotFound(f"no existe el ejemplar {eid}")
    actual = r["value"]
    if actual["estado"] != "disponible":
        raise Conflict(f"el ejemplar {eid} ya está prestado")
    nuevo = {"isbn": actual["isbn"], "estado": "prestado", "usuario": usuario,
             "desde": time.strftime("%Y-%m-%dT%H:%M:%S")}
    res = c.cas(f"ejemplar:{eid}", actual, nuevo)
    if not res["ok"]:
        raise Conflict(f"otro usuario prestó el ejemplar {eid} un instante antes")
    return {**nuevo, "ejemplar": eid, "version": res["version"]}


def devolver(eid, usuario):
    c = kv()
    r = c.get(f"ejemplar:{eid}")
    if r is None:
        raise NotFound(f"no existe el ejemplar {eid}")
    actual = r["value"]
    if actual["estado"] != "prestado" or actual.get("usuario") != usuario:
        raise Conflict(f"el ejemplar {eid} no está prestado a {usuario}")
    nuevo = {"isbn": actual["isbn"], "estado": "disponible"}
    res = c.cas(f"ejemplar:{eid}", actual, nuevo)
    if not res["ok"]:
        raise Conflict("el ejemplar cambió mientras se devolvía; intente de nuevo")
    return {**nuevo, "ejemplar": eid, "version": res["version"]}


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        log.info("%s %s", self.command, self.path)

    def _send(self, status, payload):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        return json.loads(self.rfile.read(n)) if n else {}

    def _parts(self):
        return [urllib.parse.unquote(p) for p in urllib.parse.urlparse(self.path).path.split("/") if p]

    def _run(self, fn, ok_status=200):
        try:
            return self._send(ok_status, fn())
        except Conflict as e:
            return self._send(409, {"error": str(e)})
        except NotFound as e:
            return self._send(404, {"error": str(e)})
        except (KeyError, ValueError) as e:
            return self._send(400, {"error": f"datos inválidos: {e}"})
        except KVError as e:
            return self._send(503, {"error": f"almacén no disponible: {e}"})

    def do_GET(self):
        p = self._parts()
        if p == ["salud"]:
            return self._send(200, {"ok": True, "kv_nodes": KV_NODES})
        if len(p) == 2 and p[0] == "libros":
            return self._run(lambda: consultar_libro(p[1]))
        if len(p) == 2 and p[0] == "ejemplares":
            return self._run(lambda: consultar_ejemplar(p[1]))
        return self._send(404, {"error": "ruta no encontrada"})

    def do_POST(self):
        p = self._parts()
        b = self._body()
        if p == ["libros"]:
            return self._run(lambda: registrar_libro(b), 201)
        if p == ["prestamos"]:
            return self._run(lambda: prestar(b["ejemplar"], b["usuario"]), 201)
        if p == ["devoluciones"]:
            return self._run(lambda: devolver(b["ejemplar"], b["usuario"]))
        return self._send(404, {"error": "ruta no encontrada"})


def main():
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                        format="%(asctime)s [biblioteca] %(message)s", datefmt="%H:%M:%S",
                        stream=sys.stdout)
    port = int(os.environ.get("PORT", "8080"))
    httpd = ThreadingHTTPServer(("0.0.0.0", port), Handler)
    httpd.daemon_threads = True
    log.info("servicio de biblioteca en el puerto %d; almacén: %s", port, KV_NODES)
    httpd.serve_forever()


if __name__ == "__main__":
    main()
