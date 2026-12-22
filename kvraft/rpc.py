"""Comunicación entre procesos: llamadas remotas (RPC) sobre HTTP con JSON.

Raft define solo dos RPC: RequestVote y AppendEntries. Aquí cada una es un
POST HTTP a /raft/<nombre> con un cuerpo JSON. Si el otro nodo no responde a
tiempo, la llamada devuelve None: en un sistema distribuido no se puede
distinguir un nodo caído de uno lento o de una red cortada, así que Raft
simplemente vuelve a intentar más tarde.
"""

import json
import urllib.error
import urllib.request


def http_json(method, url, body=None, timeout=1.0, headers=None):
    """Hace una petición HTTP y devuelve (status, json). Lanza OSError si falla la red."""
    data = None if body is None else json.dumps(body).encode("utf-8")
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Content-Type", "application/json")
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as e:  # respuestas 4xx/5xx también traen JSON
        raw = e.read()
        try:
            payload = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            payload = {"error": raw.decode("utf-8", "replace")}
        return e.code, payload


class RpcClient:
    def __init__(self, peers, timeout=0.5):
        self.peers = dict(peers)  # id -> url base, p. ej. {"n2": "http://n2:8000"}
        self.timeout = timeout
        # Inyección de fallos: ids con los que este nodo "no tiene red".
        self.blocked = set()

    def call(self, peer_id, method, args, sender_id):
        if peer_id in self.blocked:
            return None
        url = f"{self.peers[peer_id]}/raft/{method}"
        try:
            status, payload = http_json(
                "POST", url, args, timeout=self.timeout, headers={"X-Raft-Sender": sender_id}
            )
        except (OSError, ValueError):
            return None
        if status != 200:
            return None
        return payload
