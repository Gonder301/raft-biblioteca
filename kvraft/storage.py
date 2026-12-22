"""Estado persistente de un nodo Raft.

Raft exige guardar en disco, ANTES de responder a otro nodo:
  * current_term: el mandato (término) más reciente que el nodo conoce.
  * voted_for:   a quién votó en ese término (para no votar dos veces).
  * log:         las entradas del log (comandos con el término en que se crearon).

Así, si un nodo se cae y vuelve, no "olvida" votos ni entradas, y no puede
romper la seguridad del consenso.

Formato en disco (un directorio por nodo):
  meta.json  -> {"current_term": int, "voted_for": str | null}
  log.jsonl  -> una entrada por línea (log de solo-anexar, como un WAL)
"""

import json
import os


class PersistentState:
    def __init__(self, data_dir):
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.meta_path = os.path.join(data_dir, "meta.json")
        self.log_path = os.path.join(data_dir, "log.jsonl")
        self.current_term = 0
        self.voted_for = None
        self.log = []  # lista de {"term": int, "command": dict}; índice Raft = posición + 1
        self._load()

    # ------------------------------------------------------------------ #
    def _load(self):
        if os.path.exists(self.meta_path):
            with open(self.meta_path, encoding="utf-8") as f:
                meta = json.load(f)
            self.current_term = meta.get("current_term", 0)
            self.voted_for = meta.get("voted_for")
        if os.path.exists(self.log_path):
            with open(self.log_path, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line:
                        continue
                    try:
                        self.log.append(json.loads(line))
                    except json.JSONDecodeError:
                        # Una última línea a medio escribir (caída durante la
                        # escritura) se descarta: nunca fue confirmada al líder.
                        break

    @staticmethod
    def _fsync_write(path, text):
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            f.write(text)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)  # reemplazo atómico

    # ------------------------------------------------------------------ #
    def save_meta(self):
        self._fsync_write(
            self.meta_path,
            json.dumps({"current_term": self.current_term, "voted_for": self.voted_for}),
        )

    def append(self, entries):
        """Agrega entradas al final del log (en memoria y en disco)."""
        if not entries:
            return
        with open(self.log_path, "a", encoding="utf-8") as f:
            for e in entries:
                f.write(json.dumps(e, ensure_ascii=False) + "\n")
            f.flush()
            os.fsync(f.fileno())
        self.log.extend(entries)

    def truncate_from(self, index):
        """Borra la entrada `index` (1-based) y todas las siguientes.

        Solo ocurre en seguidores cuyo log tiene entradas que el líder actual
        no tiene (entradas no confirmadas de un líder anterior).
        """
        self.log = self.log[: index - 1]
        text = "".join(json.dumps(e, ensure_ascii=False) + "\n" for e in self.log)
        self._fsync_write(self.log_path, text)
