"""Nodo Raft: elección de líder y replicación del log.

Referencia: D. Ongaro y J. Ousterhout, "In Search of an Understandable
Consensus Algorithm (Extended Version)", USENIX ATC 2014.

Resumen de cómo funciona:

1. Roles. Cada nodo es SEGUIDOR, CANDIDATO o LÍDER. Al arrancar todos son
   seguidores.
2. Elección. Si un seguidor no recibe latidos (heartbeats) del líder durante
   un tiempo aleatorio (election timeout), sube su término, se vota a sí
   mismo y pide votos (RequestVote). Quien junta mayoría (2 de 3) es líder.
   Cada nodo vota una sola vez por término, y solo a un candidato cuyo log
   esté al menos tan actualizado como el suyo.
3. Replicación. El cliente escribe al líder. El líder agrega el comando a su
   log y lo envía a los seguidores (AppendEntries). Cuando una mayoría lo
   guardó, la entrada está CONFIRMADA (committed): se aplica a la máquina de
   estados y se responde al cliente. Una entrada confirmada nunca se pierde.
4. Latidos. El líder manda AppendEntries vacíos cada `heartbeat` segundos
   para que los seguidores sepan que sigue vivo.
5. Términos. Si un nodo ve un término mayor que el suyo, se vuelve seguidor.
   Así un líder viejo (por ejemplo, tras una partición de red) deja el cargo.

Los índices del log empiezan en 1 (como en el artículo). La entrada de
índice i está en self.store.log[i - 1].
"""

import logging
import random
import threading
import time

from .statemachine import KVStateMachine
from .storage import PersistentState

FOLLOWER, CANDIDATE, LEADER = "follower", "candidate", "leader"
MAX_BATCH = 100  # entradas máximas por AppendEntries

log = logging.getLogger("raft")


class NotLeaderError(Exception):
    def __init__(self, leader_id):
        super().__init__(f"no soy líder; líder conocido: {leader_id}")
        self.leader_id = leader_id


class NoQuorumError(Exception):
    """No se logró confirmar con una mayoría a tiempo (sin quórum)."""


class RaftNode:
    def __init__(self, node_id, peer_ids, rpc, data_dir,
                 election_timeout=(1.5, 3.0), heartbeat=0.3, request_timeout=3.0):
        self.id = node_id
        self.peer_ids = list(peer_ids)
        self.rpc = rpc
        self.election_timeout = election_timeout
        self.heartbeat = heartbeat
        self.request_timeout = request_timeout

        self.lock = threading.RLock()
        self.changed = threading.Condition(self.lock)  # avisa cuando se aplica algo o cambia el rol

        self.store = PersistentState(data_dir)  # current_term, voted_for, log (persistentes)
        self.sm = KVStateMachine()               # se reconstruye reaplicando el log

        # Estado volátil
        self.role = FOLLOWER
        self.leader_id = None
        self.commit_index = 0
        self.last_applied = 0
        self.next_index = {}   # solo líder: siguiente entrada a enviar a cada seguidor
        self.match_index = {}  # solo líder: última entrada que sabemos que cada seguidor tiene
        self.leader_since = None
        self.waiting = set()   # índices que algún cliente está esperando
        self.results = {}      # índice -> resultado de aplicar esa entrada
        self.votes = set()

        self.running = False
        self._reset_election_deadline()
        self._wake = {p: threading.Event() for p in self.peer_ids}

    # ================================================================== #
    # Utilidades del log
    # ================================================================== #
    @property
    def cluster_size(self):
        return len(self.peer_ids) + 1

    @property
    def majority(self):
        return self.cluster_size // 2 + 1

    def last_log_index(self):
        return len(self.store.log)

    def term_at(self, index):
        if index <= 0 or index > len(self.store.log):
            return 0
        return self.store.log[index - 1]["term"]

    def _reset_election_deadline(self):
        lo, hi = self.election_timeout
        self.election_deadline = time.monotonic() + random.uniform(lo, hi)

    # ================================================================== #
    # Arranque y parada
    # ================================================================== #
    def start(self):
        self.running = True
        threading.Thread(target=self._ticker, name=f"{self.id}-ticker", daemon=True).start()
        for p in self.peer_ids:
            threading.Thread(target=self._replicator, args=(p,), name=f"{self.id}->{p}",
                             daemon=True).start()
        log.info("[%s] iniciado como seguidor (término %d, %d entradas en el log)",
                 self.id, self.store.current_term, self.last_log_index())

    def stop(self):
        self.running = False
        for ev in self._wake.values():
            ev.set()

    # ================================================================== #
    # Temporizador de elección
    # ================================================================== #
    def _ticker(self):
        while self.running:
            time.sleep(0.02)
            with self.lock:
                due = self.role != LEADER and time.monotonic() >= self.election_deadline
            if due:
                self._start_election()

    def _start_election(self):
        with self.lock:
            self.role = CANDIDATE
            self.store.current_term += 1
            self.store.voted_for = self.id
            self.store.save_meta()
            self.leader_id = None
            self.votes = {self.id}
            self._reset_election_deadline()
            term = self.store.current_term
            args = {
                "term": term,
                "candidate_id": self.id,
                "last_log_index": self.last_log_index(),
                "last_log_term": self.term_at(self.last_log_index()),
            }
            log.info("[%s] sin noticias del líder: me postulo en el término %d", self.id, term)
            if len(self.votes) >= self.majority:  # clúster de un solo nodo
                self._become_leader()
                return
        for p in self.peer_ids:
            threading.Thread(target=self._ask_vote, args=(p, args), daemon=True).start()

    def _ask_vote(self, peer, args):
        resp = self.rpc.call(peer, "request_vote", args, self.id)
        if resp is None:
            return
        with self.lock:
            if resp["term"] > self.store.current_term:
                self._step_down(resp["term"])
                return
            if (self.role == CANDIDATE and self.store.current_term == args["term"]
                    and resp.get("vote_granted")):
                self.votes.add(peer)
                if len(self.votes) >= self.majority:
                    self._become_leader()

    def _become_leader(self):
        # Se llama con el lock tomado.
        self.role = LEADER
        self.leader_id = self.id
        self.leader_since = time.monotonic()
        for p in self.peer_ids:
            self.next_index[p] = self.last_log_index() + 1
            self.match_index[p] = 0
        # Entrada no-op del nuevo término: permite confirmar también las
        # entradas de términos anteriores (sección 5.4.2 y 8 del artículo).
        self.store.append([{"term": self.store.current_term, "command": {"op": "noop"}}])
        log.info("[%s] *** soy LÍDER del término %d (votos: %s) ***",
                 self.id, self.store.current_term, sorted(self.votes))
        self.changed.notify_all()
        for ev in self._wake.values():
            ev.set()

    def _step_down(self, term):
        # Se llama con el lock tomado.
        if term > self.store.current_term:
            self.store.current_term = term
            self.store.voted_for = None
            self.store.save_meta()
        if self.role != FOLLOWER:
            log.info("[%s] vuelvo a ser seguidor (término %d)", self.id, self.store.current_term)
        self.role = FOLLOWER
        self._reset_election_deadline()
        self.changed.notify_all()

    # ================================================================== #
    # RPC recibidas
    # ================================================================== #
    def handle_request_vote(self, args):
        with self.lock:
            if args["term"] > self.store.current_term:
                self._step_down(args["term"])
                self.leader_id = None
            granted = False
            if args["term"] == self.store.current_term:
                my_last = self.last_log_index()
                my_last_term = self.term_at(my_last)
                # El log del candidato debe estar al menos tan actualizado como el mío.
                up_to_date = (args["last_log_term"] > my_last_term or
                              (args["last_log_term"] == my_last_term and
                               args["last_log_index"] >= my_last))
                if self.store.voted_for in (None, args["candidate_id"]) and up_to_date:
                    granted = True
                    self.store.voted_for = args["candidate_id"]
                    self.store.save_meta()
                    self._reset_election_deadline()
                    log.info("[%s] voto por %s en el término %d",
                             self.id, args["candidate_id"], args["term"])
            return {"term": self.store.current_term, "vote_granted": granted}

    def handle_append_entries(self, args):
        with self.lock:
            term = self.store.current_term
            if args["term"] < term:
                return {"term": term, "success": False}  # líder viejo: lo rechazo
            if args["term"] > term or self.role != FOLLOWER:
                self._step_down(args["term"])
            if self.leader_id != args["leader_id"]:
                log.info("[%s] reconozco a %s como líder del término %d",
                         self.id, args["leader_id"], args["term"])
            self.leader_id = args["leader_id"]
            self._reset_election_deadline()

            prev_index, prev_term = args["prev_log_index"], args["prev_log_term"]
            # Verificación de consistencia: debo tener la entrada anterior con el mismo término.
            if prev_index > self.last_log_index():
                return {"term": self.store.current_term, "success": False,
                        "conflict_index": self.last_log_index() + 1}
            if self.term_at(prev_index) != prev_term:
                conflict_term = self.term_at(prev_index)
                i = prev_index
                while i > 1 and self.term_at(i - 1) == conflict_term:
                    i -= 1
                return {"term": self.store.current_term, "success": False, "conflict_index": i}

            # Agregar entradas nuevas; si una existente choca (mismo índice,
            # distinto término) se borra esa y todas las que siguen.
            entries = args["entries"]
            new = []
            for offset, entry in enumerate(entries):
                idx = prev_index + 1 + offset
                if idx <= self.last_log_index():
                    if self.term_at(idx) == entry["term"]:
                        continue
                    log.info("[%s] descarto entradas no confirmadas desde el índice %d",
                             self.id, idx)
                    self.store.truncate_from(idx)
                new = entries[offset:]
                break
            self.store.append(new)

            last_new = prev_index + len(entries)
            if args["leader_commit"] > self.commit_index:
                self.commit_index = min(args["leader_commit"], last_new)
                self._apply_committed()
            return {"term": self.store.current_term, "success": True, "match_index": last_new}

    # ================================================================== #
    # Replicación (solo líder)
    # ================================================================== #
    def _replicator(self, peer):
        """Un hilo por seguidor: envía entradas nuevas o latidos."""
        ev = self._wake[peer]
        while self.running:
            ev.wait(self.heartbeat)
            ev.clear()
            if not self.running:
                return
            with self.lock:
                is_leader = self.role == LEADER
            if is_leader:
                self._send_append_entries(peer)
                with self.lock:
                    pending = (self.role == LEADER and
                               self.next_index.get(peer, 1) <= self.last_log_index())
                if pending:
                    ev.set()  # quedan entradas: seguir enviando sin esperar

    def _send_append_entries(self, peer):
        """Envía un AppendEntries. Devuelve True si el seguidor aceptó nuestro mandato."""
        with self.lock:
            if self.role != LEADER:
                return False
            term = self.store.current_term
            ni = self.next_index[peer]
            prev = ni - 1
            entries = self.store.log[prev: prev + MAX_BATCH]
            args = {
                "term": term,
                "leader_id": self.id,
                "prev_log_index": prev,
                "prev_log_term": self.term_at(prev),
                "entries": entries,
                "leader_commit": self.commit_index,
            }
        resp = self.rpc.call(peer, "append_entries", args, self.id)
        if resp is None:
            return False
        with self.lock:
            if resp["term"] > self.store.current_term:
                self._step_down(resp["term"])
                self.leader_id = None
                return False
            if self.role != LEADER or self.store.current_term != term:
                return False
            if resp["success"]:
                self.match_index[peer] = max(self.match_index[peer], resp["match_index"])
                self.next_index[peer] = self.match_index[peer] + 1
                self._advance_commit()
            else:
                self.next_index[peer] = max(1, min(resp.get("conflict_index", ni - 1), ni - 1))
            return True

    def _advance_commit(self):
        # Se llama con el lock tomado. Busca el mayor N replicado en mayoría
        # cuyo término sea el actual (un líder solo confirma por conteo
        # entradas de su propio término).
        for n in range(self.last_log_index(), self.commit_index, -1):
            if self.term_at(n) != self.store.current_term:
                break
            replicas = 1 + sum(1 for p in self.peer_ids if self.match_index[p] >= n)
            if replicas >= self.majority:
                self.commit_index = n
                self._apply_committed()
                for ev in self._wake.values():
                    ev.set()  # avisar pronto el nuevo commit a los seguidores
                break

    def _apply_committed(self):
        # Se llama con el lock tomado.
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            entry = self.store.log[self.last_applied - 1]
            result = self.sm.apply(entry["command"], self.last_applied)
            if self.last_applied in self.waiting:
                self.results[self.last_applied] = result
        self.changed.notify_all()

    # ================================================================== #
    # API para clientes (la usa server.py)
    # ================================================================== #
    def submit(self, command):
        """Replica un comando y espera a que se confirme. Solo en el líder."""
        with self.lock:
            if self.role != LEADER:
                raise NotLeaderError(self.leader_id)
            term = self.store.current_term
            self.store.append([{"term": term, "command": command}])
            index = self.last_log_index()
            self.waiting.add(index)
            for ev in self._wake.values():
                ev.set()
            if self.cluster_size == 1:
                self._advance_commit()
            deadline = time.monotonic() + self.request_timeout
            try:
                while self.last_applied < index:
                    if self.role != LEADER or self.store.current_term != term:
                        raise NotLeaderError(self.leader_id)
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise NoQuorumError(
                            f"la entrada {index} no se confirmó en {self.request_timeout}s "
                            "(¿no hay mayoría de nodos alcanzables?)")
                    self.changed.wait(remaining)
                # ¿La entrada aplicada en `index` sigue siendo la nuestra?
                if self.term_at(index) != term:
                    raise NotLeaderError(self.leader_id)
                return {"index": index, "term": term, **self.results.pop(index)}
            finally:
                self.waiting.discard(index)
                self.results.pop(index, None)

    def _confirm_leadership(self):
        """Confirma con una mayoría que seguimos siendo líderes (lecturas linealizables)."""
        acks = {self.id}
        done = threading.Condition()

        def ping(p):
            ok = self._send_append_entries(p)
            with done:
                if ok:
                    acks.add(p)
                done.notify_all()

        for p in self.peer_ids:
            threading.Thread(target=ping, args=(p,), daemon=True).start()
        deadline = time.monotonic() + self.rpc.timeout + 0.2
        with done:
            while len(acks) < self.majority and time.monotonic() < deadline:
                done.wait(deadline - time.monotonic())
        return len(acks) >= self.majority

    def read(self, key, linearizable=True):
        """Lee una clave.

        linearizable=True (por defecto): solo el líder responde, y antes
        verifica con una mayoría que sigue siendo líder (técnica ReadIndex).
        Así nunca se devuelve un dato viejo, aunque haya una partición.

        linearizable=False: lectura local, rápida, pero puede estar
        desactualizada (consistencia eventual). Útil para ver el trade-off
        del teorema CAP.
        """
        if not linearizable:
            with self.lock:
                return {"item": self.sm.get(key), "applied_index": self.last_applied,
                        "stale_ok": True}
        with self.lock:
            if self.role != LEADER:
                raise NotLeaderError(self.leader_id)
            term = self.store.current_term
            deadline = time.monotonic() + self.request_timeout
            # Esperar a tener confirmada al menos la no-op de este término.
            while self.term_at(self.commit_index) != term:
                remaining = deadline - time.monotonic()
                if self.role != LEADER or remaining <= 0:
                    raise NoQuorumError("el líder aún no confirma entradas de su término")
                self.changed.wait(remaining)
            read_index = self.commit_index
        if not self._confirm_leadership():
            raise NoQuorumError("no se pudo confirmar el liderazgo con una mayoría")
        with self.lock:
            while self.last_applied < read_index:
                self.changed.wait(0.05)
            return {"item": self.sm.get(key), "applied_index": self.last_applied}

    def read_all(self):
        """Volcado de todas las claves (lectura linealizable)."""
        self.read("__probe__")  # misma verificación de liderazgo
        with self.lock:
            return self.sm.snapshot()

    # ================================================================== #
    def status(self):
        with self.lock:
            return {
                "id": self.id,
                "role": self.role,
                "term": self.store.current_term,
                "voted_for": self.store.voted_for,
                "leader": self.leader_id,
                "log_length": self.last_log_index(),
                "commit_index": self.commit_index,
                "last_applied": self.last_applied,
                "keys": len(self.sm.data),
                "match_index": dict(self.match_index) if self.role == LEADER else None,
                "blocked_peers": sorted(self.rpc.blocked),
            }
