"""Levanta un clúster local de N nodos como procesos separados (para las pruebas)."""

import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

from kvraft.rpc import http_json

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

FAST_TIMINGS = {
    "ELECTION_MIN": "0.4",
    "ELECTION_MAX": "0.8",
    "HEARTBEAT": "0.1",
    "RPC_TIMEOUT": "0.3",
    "REQUEST_TIMEOUT": "2.0",
}


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class LocalCluster:
    def __init__(self, size=3):
        self.ids = [f"n{i}" for i in range(1, size + 1)]
        self.ports = {i: free_port() for i in self.ids}
        self.urls = {i: f"http://127.0.0.1:{p}" for i, p in self.ports.items()}
        self.tmp = tempfile.mkdtemp(prefix="kvraft-")
        self.procs = {}
        self.logs = {}

    # ------------------------------------------------------------- #
    def start(self):
        for nid in self.ids:
            self.start_node(nid)
        self.wait_ready()
        return self

    def start_node(self, nid):
        peers = ",".join(f"{p}={self.urls[p]}" for p in self.ids if p != nid)
        env = {**os.environ, **FAST_TIMINGS, "NODE_ID": nid, "PORT": str(self.ports[nid]),
               "PEERS": peers, "DATA_DIR": os.path.join(self.tmp, nid),
               "PYTHONPATH": ROOT, "LOG_LEVEL": "WARNING"}
        logf = open(os.path.join(self.tmp, f"{nid}.log"), "a")
        self.logs[nid] = logf
        self.procs[nid] = subprocess.Popen([sys.executable, "-m", "kvraft.server"], env=env,
                                           stdout=logf, stderr=subprocess.STDOUT, cwd=ROOT)
        deadline = time.time() + 5
        while time.time() < deadline:
            if self.status(nid) is not None:
                return
            time.sleep(0.05)
        raise RuntimeError(f"el nodo {nid} no arrancó")

    def kill_node(self, nid):
        """Caída abrupta (SIGKILL): el proceso no tiene tiempo de despedirse."""
        p = self.procs.pop(nid, None)
        if p:
            p.send_signal(signal.SIGKILL)
            p.wait()
        f = self.logs.pop(nid, None)
        if f:
            f.close()

    def stop(self):
        for nid in list(self.procs):
            self.kill_node(nid)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def wait_ready(self):
        return self.leader()

    # ------------------------------------------------------------- #
    def status(self, nid):
        try:
            code, st = http_json("GET", self.urls[nid] + "/status", timeout=0.5)
            return st if code == 200 else None
        except OSError:
            return None

    def alive(self):
        return list(self.procs)

    def leader(self, among=None, timeout=10, exclude=()):
        """Espera hasta que haya exactamente un líder entre `among` y lo devuelve."""
        among = among or self.alive()
        deadline = time.time() + timeout
        while time.time() < deadline:
            sts = [s for s in (self.status(n) for n in among) if s]
            leaders = [s for s in sts if s["role"] == "leader" and s["id"] not in exclude]
            if leaders:
                top = max(leaders, key=lambda s: s["term"])
                # El líder debe tener confirmada la no-op de su término.
                if top["commit_index"] >= 1 and top["last_applied"] == top["commit_index"]:
                    return top["id"]
            time.sleep(0.05)
        raise TimeoutError("no se eligió líder a tiempo")

    def partition(self, nid, block):
        http_json("POST", self.urls[nid] + "/admin/partition", {"block": list(block)})

    def isolate(self, nid):
        """Corta la red entre `nid` y todos los demás (en ambos sentidos)."""
        self.partition(nid, [p for p in self.ids if p != nid])
        for other in self.ids:
            if other != nid and other in self.procs:
                st = self.status(other)
                blocked = set(st["blocked_peers"]) if st else set()
                self.partition(other, blocked | {nid})

    def heal(self):
        for nid in self.alive():
            http_json("POST", self.urls[nid] + "/admin/heal", {})

    def wait_converged(self, among=None, timeout=10):
        """Espera a que todos tengan el mismo commit_index y lo hayan aplicado."""
        among = among or self.alive()
        deadline = time.time() + timeout
        while time.time() < deadline:
            sts = [self.status(n) for n in among]
            if all(sts):
                commits = {s["commit_index"] for s in sts}
                if len(commits) == 1 and all(s["last_applied"] == s["commit_index"] for s in sts):
                    return sts
            time.sleep(0.05)
        raise TimeoutError(f"los nodos no convergieron: {[self.status(n) for n in among]}")
