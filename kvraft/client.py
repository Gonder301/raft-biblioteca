"""Cliente del almacén: conoce varios nodos y reintenta si uno falla.

Genera un client_id único y un número de secuencia por escritura, para que
un reintento (por ejemplo, tras un timeout) no se aplique dos veces.
"""

import itertools
import random
import time
import urllib.parse
import uuid

from .rpc import http_json


class KVError(Exception):
    pass


class KVClient:
    def __init__(self, nodes, timeout=10.0, request_timeout=5.0):
        self.nodes = [n.rstrip("/") for n in nodes]
        self.timeout = timeout
        self.request_timeout = request_timeout
        self.client_id = uuid.uuid4().hex[:12]
        self._seq = itertools.count(1)
        self._preferred = 0

    def _request(self, method, path, body=None, ok=(200,), not_found_ok=False):
        deadline = time.monotonic() + self.timeout
        last_error = None
        attempt = 0
        while time.monotonic() < deadline:
            node = self.nodes[(self._preferred + attempt) % len(self.nodes)]
            try:
                status, payload = http_json(method, node + path, body,
                                            timeout=self.request_timeout)
            except OSError as e:
                last_error = f"{node}: {e}"
            else:
                if status in ok:
                    self._preferred = self.nodes.index(node)
                    return payload
                if status == 404 and not_found_ok:
                    return None
                if status < 500:
                    raise KVError(f"{status}: {payload}")
                last_error = f"{node}: {status} {payload}"
            attempt += 1
            time.sleep(min(0.5, 0.05 * attempt) + random.uniform(0, 0.05))
        raise KVError(f"sin respuesta válida en {self.timeout}s; último error: {last_error}")

    @staticmethod
    def _path(key):
        return "/kv/" + urllib.parse.quote(key, safe="")

    def _write_body(self, extra):
        return {**extra, "client_id": self.client_id, "seq": next(self._seq)}

    # --------------------------------------------------------------- #
    def put(self, key, value):
        return self._request("PUT", self._path(key), self._write_body({"value": value}))

    def get(self, key, stale=False):
        q = "?consistency=stale" if stale else ""
        r = self._request("GET", self._path(key) + q, not_found_ok=True)
        return r

    def delete(self, key):
        return self._request("DELETE", self._path(key), self._write_body({}))

    def cas(self, key, expected, value):
        return self._request("POST", self._path(key) + "/cas",
                             self._write_body({"expected": expected, "value": value}))

    def all(self):
        return self._request("GET", "/kv")["data"]
