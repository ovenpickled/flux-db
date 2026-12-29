"""A local 3-node Raft cluster, shared by raft_demo.py and raft_bench.py."""
import os
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "tests"))
from flux_client import Server, Flux, free_port  # noqa: E402

BINARY = os.path.join(ROOT, "server")


def build():
    subprocess.run(["make", "-C", ROOT, "server"], check=True, stdout=subprocess.DEVNULL,
                   stderr=subprocess.DEVNULL)


def is_err(value):
    return isinstance(value, tuple) and value[0] == "err"


def call(port, *args):
    """One request on a fresh connection; None for the value if the node is down."""
    try:
        c = Flux(port)
        try:
            return c.call(*args)
        finally:
            c.close()
    except OSError:
        return ("err", -1, "unreachable")


class Cluster:
    def __init__(self, data_root, n=3):
        ids = range(1, n + 1)
        raft_ports = {i: free_port() for i in ids}
        peers = ",".join("%d=127.0.0.1:%d" % (i, p) for i, p in raft_ports.items())
        self.nodes = {}
        for i in ids:
            data = os.path.join(data_root, "node%d" % i)
            os.makedirs(data)
            port = free_port()
            self.nodes[i] = Server(data, port=port, binary=BINARY, extra_args=[
                "--metrics-port", "0", "--raft-id", str(i), "--raft-peers", peers,
                "--advertise", "127.0.0.1:%d" % port])

    def __enter__(self):
        try:
            for s in self.nodes.values():
                s.start()
        except BaseException:
            self.__exit__()
            raise
        return self

    def __exit__(self, *exc):
        for s in self.nodes.values():
            s.stop()

    def port(self, i):
        return self.nodes[i].port

    def role(self, i):
        r = call(self.port(i), "role")
        return "down" if is_err(r) else r[0].decode()

    def wait_leader(self, timeout=20):
        """The node that can actually commit, found by committing something."""
        deadline = time.time() + timeout
        while time.time() < deadline:
            for i, s in self.nodes.items():
                if s.proc.poll() is None and call(s.port, "set", "_probe", "1") is None:
                    return i
            time.sleep(0.02)
        raise RuntimeError("no leader within %ss; see node*/server.log" % timeout)
