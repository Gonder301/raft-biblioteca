"""Máquina de estados del almacén clave-valor.

Raft replica un *log* de comandos. Cada nodo aplica esos comandos, en el
mismo orden, a esta máquina de estados. Como la aplicación es determinista
(no usa la hora, ni números aleatorios, ni nada local), todos los nodos
terminan con exactamente los mismos datos: replicación de máquina de estados.

Cada clave guarda su valor y su *versión*, que es el índice del log de la
última escritura. Ese índice es un reloj lógico global: si una escritura A
tiene versión menor que B, A ocurrió antes que B en el orden total que fijó
el consenso.
"""

import copy


class KVStateMachine:
    def __init__(self):
        # clave -> {"value": <cualquier JSON>, "version": <índice del log>}
        self.data = {}
        # client_id -> {"seq": int, "result": dict}
        # Sirve para que un reintento del mismo pedido no se aplique dos veces
        # (semántica "exactamente una vez" para clientes que reintentan).
        self.sessions = {}

    # ------------------------------------------------------------------ #
    # Aplicación de comandos (solo la llama Raft, con entradas confirmadas)
    # ------------------------------------------------------------------ #
    def apply(self, command, index):
        """Aplica un comando confirmado y devuelve el resultado para el cliente."""
        op = command.get("op")
        if op == "noop":
            # El líder nuevo escribe un no-op al asumir (ver raft.py).
            return {"ok": True}

        client_id = command.get("client_id")
        seq = command.get("seq")
        if client_id is not None and seq is not None:
            previo = self.sessions.get(client_id)
            if previo is not None and seq <= previo["seq"]:
                # Pedido duplicado: devolvemos lo mismo que la primera vez.
                if seq == previo["seq"]:
                    return copy.deepcopy(previo["result"])
                return {"ok": False, "error": "pedido antiguo (seq ya superado)"}

        result = self._apply_op(op, command, index)

        if client_id is not None and seq is not None:
            self.sessions[client_id] = {"seq": seq, "result": copy.deepcopy(result)}
        return result

    def _apply_op(self, op, command, index):
        key = command.get("key")
        if op == "put":
            self.data[key] = {"value": command.get("value"), "version": index}
            return {"ok": True, "key": key, "version": index}

        if op == "delete":
            existed = key in self.data
            self.data.pop(key, None)
            return {"ok": True, "key": key, "deleted": existed, "version": index}

        if op == "cas":
            # Compare-and-set: escribe solo si el valor actual es el esperado.
            # expected = None significa "la clave no debe existir".
            actual = self.data.get(key)
            actual_value = actual["value"] if actual is not None else None
            if command.get("expected") == actual_value:
                self.data[key] = {"value": command.get("value"), "version": index}
                return {"ok": True, "key": key, "version": index}
            return {
                "ok": False,
                "key": key,
                "error": "valor actual distinto del esperado",
                "current": actual_value,
                "version": actual["version"] if actual else None,
            }

        return {"ok": False, "error": f"operación desconocida: {op!r}"}

    # ------------------------------------------------------------------ #
    # Lecturas (no pasan por el log)
    # ------------------------------------------------------------------ #
    def get(self, key):
        item = self.data.get(key)
        return copy.deepcopy(item) if item is not None else None

    def snapshot(self):
        return copy.deepcopy(self.data)
