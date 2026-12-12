import io
import unittest
from concurrent.futures import ThreadPoolExecutor

from replica import Replica, Unsupported, wire
from replica.streams import CREATE, ID_ERROR, PENDING, RANGE
from studies.design import ack, add, delete, read


class Server(unittest.TestCase):
    def setUp(self):
        self.engine = Replica()

    def test_namespace_clock_allocator_reset(self):
        for db in (0, 1):
            send = lambda *cmd: self.engine.command(*cmd, db=db)
            self.assertEqual(send(*CREATE), "OK")
            self.assertEqual(send(*add("item", "*")), "1000-0")
        self.engine.command(*read())
        self.engine.advance(123)
        self.assertEqual(self.engine.command(*PENDING), [["1000-0", "a", 123, 1]])
        self.assertEqual(self.engine.command(*add("again", "*")), "1123-0")
        self.assertEqual(self.engine.command("TIME", db=1), ["1", "0"])
        self.engine.reset()
        self.assertEqual(self.engine.command(*RANGE), [])
        self.assertEqual(self.engine.command(*CREATE), "OK")
        self.assertEqual(self.engine.command(*add("item", "*")), "1000-0")
        self.assertEqual(self.engine.command(*add("item", "*"), db=1), "1000-1")
        self.assertEqual(self.engine.command(*PENDING), [])
        for bad in (-1, True, 16):
            with self.assertRaises(Unsupported):
                self.engine.reset(bad)

    def test_history_and_cursor(self):
        c = self.engine.command
        c(*CREATE)
        c(*add())
        self.assertEqual(c(*add(ident="1000-0")), ID_ERROR)
        c(*read())
        self.assertEqual(c(*read("other", "0")), [["jobs", []]])
        c(*read(mode="0"))
        c(*delete())
        self.assertEqual(c(*read(mode="0")), [["jobs", [["1000-0", None]]]])
        self.assertEqual(c(*PENDING)[0][-1], 2)
        self.assertEqual(c(*ack()), 1)
        self.assertEqual(c(*ack()), 0)
        self.assertEqual(c(*add()), "1000-1")
        c(*read(noack=True))
        self.assertIsNone(c(*read()))
        self.assertEqual(c(*PENDING), [])
        with self.assertRaises(Unsupported):
            c("AUTH", "invalid")

    def test_shared_db_writes_are_atomic(self):
        self.engine.command(*CREATE)
        with ThreadPoolExecutor(max_workers=4) as pool:
            ids = set(pool.map(lambda n: self.engine.command(*add(str(n))), range(30)))
        self.assertEqual(ids, {f"1000-{n}" for n in range(30)})

    def test_wire_frames(self):
        with self.engine.connect() as client, client.makefile("rb") as reader:
            client.settimeout(5)
            commands = [["SELECT", "1"], CREATE, add("OK"), RANGE, ["REPLICA", "RESET"], RANGE]
            client.sendall(b"".join(wire.encode(cmd) for cmd in commands))
            self.assertEqual(
                [wire.decode(reader) for _ in commands],
                ["OK", "OK", "1000-0", [["1000-0", ["job", "OK"]]], "OK", []],
            )
            client.sendall(wire.encode(["SET", "private", "data"]))
            self.assertTrue(reader.readline().startswith(b"-UNSUPPORTED "))
            client.sendall(b"*1000000000\r\n")
            self.assertTrue(reader.readline().startswith(b"-UNSUPPORTED "))
        for bad in [b"*1\r\n$2\r\nx\r\n", b"*1\r\n*-1\r\n", b"*33\r\n"]:
            with self.assertRaises(Unsupported):
                wire.decode(io.BytesIO(bad), request=True)

    def test_thread_isolation_over_wire(self):
        def job(db):
            with self.engine.connect() as client, client.makefile("rb") as reader:
                client.settimeout(5)
                commands = [["SELECT", str(db)], CREATE, add(str(db)), RANGE]
                client.sendall(b"".join(map(wire.encode, commands)))
                return [wire.decode(reader) for _ in commands][-1]

        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(job, range(6)))
        self.assertEqual(results, [[["1000-0", ["job", str(i)]]] for i in range(6)])
