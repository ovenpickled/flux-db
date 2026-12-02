"""Minimal Flux DB client + test server harness (binary protocol, no deps)."""
import os
import signal
import socket
import struct
import subprocess
import time
import zlib

TAG_NIL, TAG_ERR, TAG_STR, TAG_INT, TAG_DBL, TAG_ARR = range(6)


def _b(x):
    return x if isinstance(x, bytes) else str(x).encode()


def encode_request(*args):
    body = struct.pack("<I", len(args))
    for a in args:
        a = _b(a)
        body += struct.pack("<I", len(a)) + a
    return struct.pack("<I", len(body)) + body


def _decode(buf, pos=0):
    tag = buf[pos]
    pos += 1
    if tag == TAG_NIL:
        return None, pos
    if tag == TAG_ERR:
        code, n = struct.unpack_from("<II", buf, pos)
        pos += 8
        return ("err", code, buf[pos:pos + n].decode()), pos + n
    if tag == TAG_STR:
        (n,) = struct.unpack_from("<I", buf, pos)
        pos += 4
        return bytes(buf[pos:pos + n]), pos + n
    if tag == TAG_INT:
        return struct.unpack_from("<q", buf, pos)[0], pos + 8
    if tag == TAG_DBL:
        return struct.unpack_from("<d", buf, pos)[0], pos + 8
    if tag == TAG_ARR:
        (n,) = struct.unpack_from("<I", buf, pos)
        pos += 4
        out = []
        for _ in range(n):
            v, pos = _decode(buf, pos)
            out.append(v)
        return out, pos
    raise ValueError("bad tag %d" % tag)


class Flux:
    def __init__(self, port, host="127.0.0.1"):
        self.sock = socket.create_connection((host, port), timeout=15)

    def _read_exact(self, n):
        buf = b""
        while len(buf) < n:
            chunk = self.sock.recv(n - len(buf))
            if not chunk:
                raise ConnectionError("server closed the connection")
            buf += chunk
        return buf

    def _read_response(self):
        (n,) = struct.unpack("<I", self._read_exact(4))
        value, used = _decode(self._read_exact(n))
        assert used == n, "trailing bytes in response"
        return value

    def call(self, *args):
        self.sock.sendall(encode_request(*args))
        return self._read_response()

    def pipeline(self, cmds):
        """Send every command in ONE write, then read all responses."""
        self.sock.sendall(b"".join(encode_request(*c) for c in cmds))
        return [self._read_response() for _ in cmds]

    def close(self):
        self.sock.close()


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class Server:
    def __init__(self, data_dir, port=None, fsync=None, extra_args=(), env=None, binary="./server"):
        self.data_dir = data_dir
        self.port = port or free_port()
        self.fsync = fsync
        self.extra_args = list(extra_args)
        self.env = env
        self.binary = binary
        self.proc = None

    @property
    def wal_path(self):
        return os.path.join(self.data_dir, "wal.log")

    def start(self, wait=True):
        args = [self.binary, "--port", str(self.port), "--data-dir", self.data_dir]
        if self.fsync:
            args += ["--fsync", self.fsync]
        args += self.extra_args
        log = open(os.path.join(self.data_dir, "server.log"), "ab")
        self.proc = subprocess.Popen(args, stderr=log, stdout=log, env=self.env)
        if wait:
            self.wait_ready()
        return self

    def wait_ready(self, timeout=10):
        deadline = time.time() + timeout
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError("server exited early with code %s\n%s" % (self.proc.returncode, self.log()))
            try:
                socket.create_connection(("127.0.0.1", self.port), timeout=0.2).close()
                return
            except OSError:
                time.sleep(0.02)
        raise RuntimeError("server did not start\n" + self.log())

    def client(self):
        return Flux(self.port)

    def kill9(self):
        """Simulate a crash: no shutdown hooks, no flushing."""
        self.proc.send_signal(signal.SIGKILL)
        self.proc.wait()

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait()

    def restart_after_crash(self):
        self.kill9()
        return self.start()

    def log(self):
        try:
            return open(os.path.join(self.data_dir, "server.log")).read()
        except OSError:
            return ""


# ---- independent reader for the on-disk WAL format --------------------------
# Deliberately re-implemented here (not shared with the C++), so the tests also
# prove the file layout matches what wal.h documents, and that the CRC is a
# standard CRC-32 (zlib.crc32).

MAGIC = b"FLUXWAL1"


def read_wal(path):
    """Return a list of (index, term, type, [args]) and verify every CRC."""
    data = open(path, "rb").read()
    assert data[:8] == MAGIC, "bad WAL magic"
    pos, out, last = 8, [], 0
    while pos < len(data):
        n, crc = struct.unpack_from("<II", data, pos)
        payload = data[pos + 8:pos + 8 + n]
        assert len(payload) == n, "truncated record"
        assert zlib.crc32(payload) & 0xFFFFFFFF == crc, "crc mismatch"
        index, term, typ, nargs = struct.unpack_from("<QQBI", payload, 0)
        assert index == last + 1, "index gap"
        last = index
        p, args = 21, []
        for _ in range(nargs):
            (ln,) = struct.unpack_from("<I", payload, p)
            p += 4
            args.append(payload[p:p + ln])
            p += ln
        assert p == n
        out.append((index, term, typ, args))
        pos += 8 + n
    return out


def wal_cmds(path):
    return [tuple(a.decode("latin-1") for a in r[3]) for r in read_wal(path)]
