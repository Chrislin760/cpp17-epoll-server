import socket
import subprocess
import sys
import time
import unittest


class ServerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.proc = subprocess.Popen(["./server", "0", "2"], stdout=subprocess.PIPE, text=True)
        cls.port = int(cls.proc.stdout.readline().strip().split(":")[-1])

    @classmethod
    def tearDownClass(cls):
        cls.proc.terminate()
        cls.proc.wait(timeout=5)
        cls.proc.stdout.close()

    def connect(self):
        sock = socket.create_connection(("127.0.0.1", self.port), timeout=5)
        self.addCleanup(sock.close)
        f = sock.makefile("rb")
        self.addCleanup(f.close)
        return sock, f

    def test_split_and_pipeline(self):
        s, f = self.connect()
        s.sendall(b"PU")
        time.sleep(0.02)
        s.sendall(b"T 233 -12\r\nGET 233\nPING\n")
        s.shutdown(socket.SHUT_WR)
        self.assertEqual(f.read(), b"OK\nVALUE -12\nPONG\n")

    def test_shared(self):
        a, fa = self.connect()
        b, fb = self.connect()
        a.sendall(b"PUT 230 2147483647\n")
        self.assertEqual(fa.readline(), b"OK\n")
        b.sendall(b"GET 230\n")
        self.assertEqual(fb.readline(), b"VALUE 2147483647\n")

    def test_parse(self):
        s, f = self.connect()
        s.sendall(b"PUT 256 1\nPUT 255 2147483648\nGET 255\nPING x\n\n")
        self.assertEqual([f.readline() for _ in range(5)],
                         [b"ERR request\n"]*2+[b"EMPTY\n"]+[b"ERR request\n"]*2)

    def test_limit(self):
        s, f = self.connect()
        s.sendall(b"PING" + b" "*124 + b"\n" + b"x"*129)
        self.assertEqual(f.read(), b"PONG\nERR too-long\n")

    def test_idle(self):
        s, f = self.connect()
        s.sendall(b"PI")
        self.assertEqual(f.read(1), b"")

    def test_reconnect(self):
        for i in range(60):
            with socket.create_connection(("127.0.0.1", self.port), timeout=3) as old:
                old.sendall(b"GET 230\n")
        s, f = self.connect()
        s.sendall(b"PING\n"*1000)
        self.assertEqual(f.read(5000), b"PONG\n"*1000)

    def test_concurrent(self):
        subprocess.run([sys.executable, "tools/load.py", "--port", str(self.port),
                        "--clients", "32", "--rounds", "50"], check=True, timeout=30)


if __name__ == "__main__":
    unittest.main(verbosity=2)
