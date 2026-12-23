"""Run with: python test_miniredis.py"""
import os
import subprocess
import sys
import tempfile
import time
import unittest

from client import MiniRedis, ReplyError

HERE = os.path.dirname(os.path.abspath(__file__))
PORT = 6397


class MiniRedisTest(unittest.TestCase):
    def start(self, *extra):
        self.proc = subprocess.Popen(
            [sys.executable, os.path.join(HERE, "miniredis.py"),
             "--port", str(PORT), "--aof", self.aof, *extra],
            stdout=subprocess.PIPE)
        self.proc.stdout.readline()
        for _ in range(50):
            try:
                self.r = MiniRedis(port=PORT)
                return
            except OSError:
                time.sleep(0.05)
        self.fail("server did not start")

    def stop(self):
        self.r.close()
        self.proc.kill()  # hard kill, like a crash
        self.proc.wait()
        self.proc.stdout.close()

    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.aof = os.path.join(self.dir.name, "test.aof")
        self.start()

    def tearDown(self):
        self.stop()
        self.dir.cleanup()

    def test_types(self):
        run = self.r.execute
        self.assertEqual(run("SET", "a", "1"), "OK")
        self.assertEqual(run("INCR", "a"), 2)
        self.assertEqual(run("GET", "a"), b"2")
        self.assertIsNone(run("SET", "a", "9", "NX"))
        run("RPUSH", "l", "x", "y", "z")
        self.assertEqual(run("LRANGE", "l", 0, -1), [b"x", b"y", b"z"])
        self.assertEqual(run("LPOP", "l"), b"x")
        run("HSET", "h", "name", "asha", "age", 30)
        self.assertEqual(run("HGETALL", "h"), [b"name", b"asha", b"age", b"30"])
        self.assertEqual(run("SADD", "s", "p", "q", "p"), 2)
        run("ZADD", "z", 50, "ann", 90, "bob", 70, "cy")
        self.assertEqual(run("ZREVRANGE", "z", 0, 1, "WITHSCORES"),
                         [b"bob", b"90", b"cy", b"70"])
        self.assertEqual(run("ZRANK", "z", "cy"), 1)
        with self.assertRaises(ReplyError):
            run("LPUSH", "a", "oops")

    def test_expiry(self):
        self.r.execute("SET", "t", "v", "PX", 100)
        self.assertEqual(self.r.execute("GET", "t"), b"v")
        time.sleep(0.25)
        self.assertIsNone(self.r.execute("GET", "t"))
        self.assertEqual(self.r.execute("TTL", "t"), -2)

    def test_transaction(self):
        run = self.r.execute
        run("MULTI")
        self.assertEqual(run("INCR", "n"), "QUEUED")
        run("INCR", "n")
        self.assertEqual(run("EXEC"), [1, 2])

    def test_persistence_and_rewrite(self):
        run = self.r.execute
        run("SET", "kept", "yes")
        run("SET", "gone", "x", "PX", 300)
        run("INCR", "gone_counter")
        run("PEXPIRE", "gone_counter", 300)
        run("ZADD", "z", 1.5, "m")
        for _ in range(100):
            run("INCR", "hits")
        before = os.path.getsize(self.aof)
        run("REWRITEAOF")
        self.assertLess(os.path.getsize(self.aof), before)
        self.stop()
        with open(self.aof, "ab") as f:
            f.write(b"*3\r\n$3\r\nSET\r\n$1")  # half-written command
        time.sleep(0.4)
        self.start()
        run = self.r.execute
        self.assertEqual(run("GET", "kept"), b"yes")
        self.assertEqual(run("GET", "hits"), b"100")
        self.assertEqual(run("ZSCORE", "z", "m"), b"1.5")
        self.assertIsNone(run("GET", "gone"))
        self.assertIsNone(run("GET", "gone_counter"))

    def test_pubsub(self):
        sub = MiniRedis(port=PORT)
        sub.execute("SUBSCRIBE", "news")
        self.assertEqual(self.r.execute("PUBLISH", "news", "hi"), 1)
        self.assertEqual(sub.read(), [b"message", b"news", b"hi"])
        sub.close()

    def test_auth_and_eviction(self):
        self.stop()
        self.start("--requirepass", "pw", "--maxkeys", "2")
        with self.assertRaises(ReplyError):
            self.r.execute("GET", "a")
        self.r.execute("AUTH", "pw")
        for key in ("a", "b"):
            self.r.execute("SET", key, 1)
        self.r.execute("GET", "a")
        self.r.execute("SET", "c", 1)
        self.assertEqual(sorted(self.r.execute("KEYS", "*")), [b"a", b"c"])


if __name__ == "__main__":
    unittest.main()
