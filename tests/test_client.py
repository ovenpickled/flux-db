#!/usr/bin/env python3
"""Exit status of the real CLI, including server and I/O failures."""
import os
import socket
import struct
import subprocess
import tempfile
import unittest

from flux_client import Server, encode_request


class ClientExitTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix="flux-client.")
        self.addCleanup(self.tmp.cleanup)

    def client_env(self, port):
        return dict(os.environ, FLUX_HOST="127.0.0.1", FLUX_PORT=str(port))

    def run_client(self, port, *args):
        return subprocess.run(
            ["./client", *args], env=self.client_env(port),
            capture_output=True, text=True, timeout=5,
        )

    def fake_reply(self, reply):
        # Wait for the whole real request before closing or sending a partial
        # reply, so TCP timing cannot turn a read failure into a write failure.
        request = encode_request("get", "key")
        with socket.socket() as listener:
            listener.bind(("127.0.0.1", 0))
            listener.listen()
            listener.settimeout(5)
            port = listener.getsockname()[1]
            proc = subprocess.Popen(
                ["./client", "get", "key"], env=self.client_env(port),
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            try:
                conn, _ = listener.accept()
                with conn:
                    conn.settimeout(5)
                    received = b""
                    while len(received) < len(request):
                        chunk = conn.recv(len(request) - len(received))
                        self.assertTrue(chunk, "client closed before sending request")
                        received += chunk
                    self.assertEqual(received, request)
                    if reply:
                        conn.sendall(reply)
                    conn.shutdown(socket.SHUT_WR)
                out, err = proc.communicate(timeout=5)
                return subprocess.CompletedProcess(proc.args, proc.returncode, out, err)
            finally:
                if proc.poll() is None:
                    proc.kill()
                proc.communicate(timeout=5)

    def test_success_including_nil_is_zero(self):
        server = Server(self.tmp.name, extra_args=["--metrics-port", "0"])
        self.addCleanup(server.stop)
        server.start()
        for args, expected in [
            (("get", "missing"), "(nil)\n"),
            (("set", "key", "value"), "(nil)\n"),
            (("get", "key"), "(str) value\n"),
            (("keys",), "(arr) len=1\n(str) key\n(arr) end\n"),
        ]:
            with self.subTest(args=args):
                result = self.run_client(server.port, *args)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(result.stdout, expected)

    def test_server_error_is_nonzero_and_keeps_output(self):
        server = Server(self.tmp.name, extra_args=["--metrics-port", "0"])
        self.addCleanup(server.stop)
        server.start()
        result = self.run_client(server.port, "not-a-command")
        self.assertEqual(result.stdout, "(err) 1 unknown command.\n")
        self.assertNotEqual(result.returncode, 0)

    def test_eof_before_reply_is_nonzero(self):
        result = self.fake_reply(b"")
        self.assertEqual(result.stderr, "EOF\n")
        self.assertNotEqual(result.returncode, 0)

    def test_incomplete_reply_is_nonzero(self):
        result = self.fake_reply(struct.pack("<I", 9) + b"\x03")
        self.assertEqual(result.stderr, "read() error\n")
        self.assertNotEqual(result.returncode, 0)

    def test_invalid_reply_is_nonzero(self):
        result = self.fake_reply(struct.pack("<I", 1) + b"\xff")
        self.assertEqual(result.stderr, "bad response\n")
        self.assertNotEqual(result.returncode, 0)

    def test_array_with_error_is_nonzero_and_preserves_printing(self):
        # Even an error nested among otherwise valid values must signal failure.
        msg = b"failed"
        payload = b"\x05" + struct.pack("<I", 3) + b"\x00"
        payload += b"\x01" + struct.pack("<II", 4, len(msg)) + msg
        payload += b"\x03" + struct.pack("<q", 7)
        result = self.fake_reply(struct.pack("<I", len(payload)) + payload)
        self.assertEqual(result.stdout, "(arr) len=3\n(nil)\n(err) 4 failed\n(int) 7\n(arr) end\n")
        self.assertNotEqual(result.returncode, 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
