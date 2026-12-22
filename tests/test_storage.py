import os
import tempfile
import unittest

from kvraft.storage import PersistentState


class StorageTest(unittest.TestCase):
    def test_survives_restart(self):
        d = tempfile.mkdtemp()
        s = PersistentState(d)
        s.current_term, s.voted_for = 4, "n2"
        s.save_meta()
        s.append([{"term": 1, "command": {"op": "noop"}},
                  {"term": 4, "command": {"op": "put", "key": "a", "value": "á"}}])
        s2 = PersistentState(d)  # "reinicio" del nodo
        self.assertEqual((s2.current_term, s2.voted_for), (4, "n2"))
        self.assertEqual(len(s2.log), 2)
        self.assertEqual(s2.log[1]["command"]["value"], "á")

    def test_truncate(self):
        d = tempfile.mkdtemp()
        s = PersistentState(d)
        s.append([{"term": 1, "command": {"op": "noop"}} for _ in range(5)])
        s.truncate_from(3)
        self.assertEqual(len(s.log), 2)
        self.assertEqual(len(PersistentState(d).log), 2)

    def test_torn_last_line_is_ignored(self):
        d = tempfile.mkdtemp()
        s = PersistentState(d)
        s.append([{"term": 1, "command": {"op": "noop"}}])
        with open(os.path.join(d, "log.jsonl"), "a") as f:
            f.write('{"term": 1, "comm')  # caída en mitad de una escritura
        self.assertEqual(len(PersistentState(d).log), 1)


if __name__ == "__main__":
    unittest.main()
