#!/usr/bin/env python3

CASES = r'''
$ ./client zscore asdf n1
(nil)
$ ./client zquery xxx 1 asdf 1 10
(arr) len=0
(arr) end
$ ./client zadd zset 1 n1
(int) 1
$ ./client zadd zset 2 n2
(int) 1
$ ./client zadd zset 1.1 n1
(int) 0
$ ./client zscore zset n1
(dbl) 1.1
$ ./client zquery zset 1 "" 0 10
(arr) len=4
(str) n1
(dbl) 1.1
(str) n2
(dbl) 2
(arr) end
$ ./client zquery zset 1.1 "" 1 10
(arr) len=2
(str) n2
(dbl) 2
(arr) end
$ ./client zquery zset 1.1 "" 2 10
(arr) len=0
(arr) end
$ ./client zrem zset adsf
(int) 0
$ ./client zrem zset n1
(int) 1
$ ./client zquery zset 1 "" 0 10
(arr) len=2
(str) n2
(dbl) 2
(arr) end
'''

import os
import shlex
import shutil
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from flux_client import Server  # noqa: E402

cmds = []
outputs = []
lines = CASES.splitlines()
for x in lines:
    x = x.strip()
    if not x:
        continue
    if x.startswith('$ '):
        cmds.append(x[2:])
        outputs.append('')
    else:
        outputs[-1] = outputs[-1] + x + '\n'

assert len(cmds) == len(outputs)

# run against a private server so the expected outputs always start from empty state
data_dir = tempfile.mkdtemp(prefix="fluxcmds.")
server = Server(data_dir).start()
env = dict(os.environ, FLUX_PORT=str(server.port))
try:
    for cmd, expect in zip(cmds, outputs):
        out = subprocess.check_output(shlex.split(cmd), env=env).decode('utf-8')
        assert out == expect, f'cmd:{cmd} out:{out} expect:{expect}'
finally:
    server.stop()
    shutil.rmtree(data_dir, ignore_errors=True)
print("test_cmds: all cases passed")
