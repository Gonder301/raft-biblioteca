"""Servidor HTTP de un nodo: API REST para clientes + endpoints internos de Raft.

API para clientes (JSON):
  GET    /kv/<clave>                 lectura linealizable (por defecto)
  GET    /kv/<clave>?consistency=stale  lectura local, puede estar desactualizada
  PUT    /kv/<clave>    {"value": ...}
  DELETE /kv/<clave>
  POST   /kv/<clave>/cas {"expected": ..., "value": ...}   compare-and-set
  GET    /kv                          todas las claves
  GET    /status                      estado Raft del nodo

Cualquier nodo acepta pedidos: si no es el líder, reenvía el pedido al líder
(transparencia de ubicación: el cliente no necesita saber quién es el líder).
Los pedidos de escritura pueden traer client_id y seq para no duplicarse
si el cliente reintenta.

Internos:
  POST /raft/request_vote, POST /raft/append_entries
  POST /admin/partition {"block": ["n2", ...]}   simula un corte de red
  POST /admin/heal                                quita el corte
"""

import argparse
import json
import logging
import os
import signal
import sys
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from .raft import NoQuorumError, NotLeaderError, RaftNode
from .rpc import RpcClient, http_json


def parse_peers(text):
    """'n2=http://n2:8000,n3=http://n3:8000' -> {'n2': 'http://n2:8000', ...}"""
    peers = {}
    for part in filter(None, (p.strip() for p in (text or "").split(","))):
        pid, url = part.split("=", 1)
        peers[pid.strip()] = url.strip().rstrip("/")
    return peers


class NodeServer:
    def __init__(self, node_id, port, peers, data_dir, election_timeout, heartbeat,
                 rpc_timeout, request_timeout):
        self.node_id = node_id
        self.peers = peers
        self.rpc = RpcClient(peers, timeout=rpc_timeout)
        self.node = RaftNode(node_id, list(peers), self.rpc, data_dir,
                             election_timeout=election_timeout, heartbeat=heartbeat,
                             request_timeout=request_timeout)
        handler = self._make_handler()
        self.httpd = ThreadingHTTPServer(("0.0.0.0", port), handler)
        self.httpd.daemon_threads = True

    def serve_forever(self):
        self.node.start()
        logging.getLogger("server").info("[%s] escuchando en el puerto %d",
                                         self.node_id, self.httpd.server_address[1])
        self.httpd.serve_forever(poll_interval=0.2)

    def shutdown(self):
        self.node.stop()
        self.httpd.shutdown()

    # ------------------------------------------------------------------ #
    def _make_handler(self):
        server = self
        node = self.node

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):  # silenciar log de cada petición
                pass

            # ---------------- utilidades ----------------
            def _send(self, status, payload, extra_headers=None):
                body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("X-Node-Id", server.node_id)
                for k, v in (extra_headers or {}).items():
                    self.send_header(k, v)
                self.end_headers()
                self.wfile.write(body)

            def _body(self):
                length = int(self.headers.get("Content-Length") or 0)
                if length == 0:
                    return {}
                return json.loads(self.rfile.read(length))

            def _route(self):
                parsed = urllib.parse.urlparse(self.path)
                parts = [urllib.parse.unquote(p) for p in parsed.path.split("/") if p]
                query = urllib.parse.parse_qs(parsed.query)
                return parts, query

            def _forward_to_leader(self, leader_id, method, body):
                """Reenvía el pedido del cliente al líder (proxy)."""
                if self.headers.get("X-Forwarded-By"):
                    return self._send(503, {"error": "reenvío en bucle; elección en curso"})
                if leader_id is None or leader_id not in server.peers:
                    return self._send(503, {"error": "no hay líder conocido (elección en curso)",
                                            "node": server.node_id})
                if leader_id in server.rpc.blocked:
                    return self._send(503, {"error": "el líder no es alcanzable (partición)",
                                            "node": server.node_id})
                url = server.peers[leader_id] + self.path
                try:
                    status, payload = http_json(method, url, body if method != "GET" else None,
                                                timeout=node.request_timeout + 1,
                                                headers={"X-Forwarded-By": server.node_id})
                except OSError as e:
                    return self._send(503, {"error": f"no se pudo contactar al líder: {e}"})
                return self._send(status, payload, {"X-Forwarded-To": leader_id})

            def _client_op(self, method, fn, body=None):
                try:
                    return self._send(200, fn())
                except NotLeaderError as e:
                    return self._forward_to_leader(e.leader_id, method, body)
                except NoQuorumError as e:
                    return self._send(503, {"error": str(e), "node": server.node_id})

            # ---------------- GET ----------------
            def do_GET(self):
                parts, query = self._route()
                if parts == ["status"]:
                    return self._send(200, node.status())
                if parts == ["kv"]:
                    return self._client_op("GET", lambda: {"data": node.read_all(),
                                                           "served_by": server.node_id})
                if len(parts) == 2 and parts[0] == "kv":
                    key = parts[1]
                    stale = query.get("consistency", ["strong"])[0] == "stale"

                    def do():
                        r = node.read(key, linearizable=not stale)
                        if r["item"] is None:
                            raise KeyError(key)
                        return {"key": key, "value": r["item"]["value"],
                                "version": r["item"]["version"], "served_by": server.node_id,
                                "consistency": "stale" if stale else "linearizable"}
                    try:
                        return self._client_op("GET", do)
                    except KeyError:
                        return self._send(404, {"error": "clave no encontrada", "key": key,
                                                "served_by": server.node_id})
                return self._send(404, {"error": "ruta no encontrada"})

            # ---------------- PUT / DELETE ----------------
            def _write(self, method, command, body):
                for f in ("client_id", "seq"):
                    if f in body:
                        command[f] = body[f]
                return self._client_op(method, lambda: {**node.submit(command),
                                                        "served_by": server.node_id}, body)

            def do_PUT(self):
                parts, _ = self._route()
                if len(parts) == 2 and parts[0] == "kv":
                    body = self._body()
                    if "value" not in body:
                        return self._send(400, {"error": "falta 'value'"})
                    return self._write("PUT", {"op": "put", "key": parts[1],
                                               "value": body["value"]}, body)
                return self._send(404, {"error": "ruta no encontrada"})

            def do_DELETE(self):
                parts, _ = self._route()
                if len(parts) == 2 and parts[0] == "kv":
                    body = self._body()
                    return self._write("DELETE", {"op": "delete", "key": parts[1]}, body)
                return self._send(404, {"error": "ruta no encontrada"})

            # ---------------- POST ----------------
            def do_POST(self):
                parts, _ = self._route()
                body = self._body()
                if len(parts) == 2 and parts[0] == "raft":
                    sender = self.headers.get("X-Raft-Sender")
                    if sender in server.rpc.blocked:
                        return self._send(503, {"error": "partición simulada"})
                    if parts[1] == "request_vote":
                        return self._send(200, node.handle_request_vote(body))
                    if parts[1] == "append_entries":
                        return self._send(200, node.handle_append_entries(body))
                if len(parts) == 3 and parts[0] == "kv" and parts[2] == "cas":
                    if "value" not in body:
                        return self._send(400, {"error": "falta 'value'"})
                    return self._write("POST", {"op": "cas", "key": parts[1],
                                                "expected": body.get("expected"),
                                                "value": body["value"]}, body)
                if parts == ["admin", "partition"]:
                    server.rpc.blocked = set(body.get("block", []))
                    logging.getLogger("server").warning(
                        "[%s] PARTICIÓN SIMULADA: sin red hacia %s", server.node_id,
                        sorted(server.rpc.blocked))
                    return self._send(200, {"blocked": sorted(server.rpc.blocked)})
                if parts == ["admin", "heal"]:
                    server.rpc.blocked = set()
                    logging.getLogger("server").warning("[%s] red restablecida", server.node_id)
                    return self._send(200, {"blocked": []})
                return self._send(404, {"error": "ruta no encontrada"})

        return Handler


def main(argv=None):
    p = argparse.ArgumentParser(description="Nodo del almacén clave-valor replicado (Raft)")
    p.add_argument("--id", default=os.environ.get("NODE_ID", "n1"))
    p.add_argument("--port", type=int, default=int(os.environ.get("PORT", "8000")))
    p.add_argument("--peers", default=os.environ.get("PEERS", ""),
                   help="lista id=url separada por comas")
    p.add_argument("--data-dir", default=os.environ.get("DATA_DIR", "./data"))
    p.add_argument("--election-min", type=float, default=float(os.environ.get("ELECTION_MIN", "1.5")))
    p.add_argument("--election-max", type=float, default=float(os.environ.get("ELECTION_MAX", "3.0")))
    p.add_argument("--heartbeat", type=float, default=float(os.environ.get("HEARTBEAT", "0.3")))
    p.add_argument("--rpc-timeout", type=float, default=float(os.environ.get("RPC_TIMEOUT", "0.5")))
    p.add_argument("--request-timeout", type=float,
                   default=float(os.environ.get("REQUEST_TIMEOUT", "3.0")))
    a = p.parse_args(argv)

    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(message)s", datefmt="%H:%M:%S", stream=sys.stdout)
    srv = NodeServer(a.id, a.port, parse_peers(a.peers), a.data_dir,
                     (a.election_min, a.election_max), a.heartbeat, a.rpc_timeout,
                     a.request_timeout)

    def on_term(signum, frame):
        threading.Thread(target=srv.shutdown, daemon=True).start()
    signal.signal(signal.SIGTERM, on_term)
    srv.serve_forever()


if __name__ == "__main__":
    main()
