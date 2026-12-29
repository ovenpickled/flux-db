'use strict';
// Runs a 3-node Flux DB Raft cluster as child processes, watches it through each
// node's /metrics, and speaks the binary protocol to it.

const EventEmitter = require('events');
const fs = require('fs');
const http = require('http');
const net = require('net');
const path = require('path');
const { spawn } = require('child_process');

const HOST = '127.0.0.1';
const IDS = [1, 2, 3];
const SERVER_BIN = process.env.SERVER_BIN || path.join(__dirname, '..', 'bin', 'server');
const DATA_DIR = path.resolve(process.env.DATA_DIR || path.join(__dirname, '..', 'data'));
const TICK_MS = process.env.RAFT_TICK_MS || '150';   // small shared CPUs need slack
const SNAPSHOT_ENTRIES = process.env.SNAPSHOT_ENTRIES || '200';  // low, so visitors see it
const AUTO_RESTART_MS = 20_000;
const AUTO_THAW_MS = 15_000;

const clientPort = (id) => 1233 + id;
const raftPort = (id) => 7000 + id;
const metricsPort = (id) => 9100 + id;
const PEERS = IDS.map((id) => `${id}=${HOST}:${raftPort(id)}`).join(',');

const TAG = { NIL: 0, ERR: 1, STR: 2, INT: 3, DBL: 4, ARR: 5 };
const MAX_ITEMS_SHOWN = 200;

function encodeRequest(tokens) {
  const parts = tokens.map((t) => Buffer.from(t, 'utf8'));
  const length = parts.reduce((n, b) => n + 4 + b.length, 4);
  const out = Buffer.alloc(4 + length);
  let off = out.writeUInt32LE(length, 0);
  off = out.writeUInt32LE(parts.length, off);
  for (const b of parts) {
    off = out.writeUInt32LE(b.length, off);
    off += b.copy(out, off);
  }
  return out;
}

function printable(s) {
  // eslint-disable-next-line no-control-regex
  return s.replace(/[\x00-\x09\x0b-\x1f\x7f]/g, (c) => `\\x${c.charCodeAt(0).toString(16).padStart(2, '0')}`);
}

function decode(buf, off, depth) {
  if (depth > 16 || off >= buf.length) throw new Error('bad response');
  switch (buf[off]) {
    case TAG.NIL:
      return { text: '(nil)', next: off + 1 };
    case TAG.ERR: {
      const code = buf.readUInt32LE(off + 1);
      const end = off + 9 + buf.readUInt32LE(off + 5);
      const message = printable(buf.toString('utf8', off + 9, end));
      return { text: `(error) [${code}] ${message}`, code, message, next: end };
    }
    case TAG.STR: {
      const end = off + 5 + buf.readUInt32LE(off + 1);
      const s = printable(buf.toString('utf8', off + 5, end));
      return { text: `"${s.replace(/\\/g, '\\\\').replace(/"/g, '\\"')}"`, next: end };
    }
    case TAG.INT:
      return { text: `(integer) ${buf.readBigInt64LE(off + 1)}`, next: off + 9 };
    case TAG.DBL:
      return { text: `(double) ${buf.readDoubleLE(off + 1)}`, next: off + 9 };
    case TAG.ARR: {
      const n = buf.readUInt32LE(off + 1);
      let next = off + 5;
      const lines = [];
      for (let i = 0; i < n; i++) {
        const item = decode(buf, next, depth + 1);
        next = item.next;
        if (i < MAX_ITEMS_SHOWN) lines.push(`${i + 1}) ${item.text}`);
      }
      if (n > MAX_ITEMS_SHOWN) lines.push(`... (${n - MAX_ITEMS_SHOWN} more)`);
      return { text: n === 0 ? '(empty array)' : lines.join('\n'), next };
    }
    default:
      throw new Error('unknown tag');
  }
}

// Send requests on one connection. Resolves { sent, replies }: `sent` false means
// nothing left this process, so retrying is safe.
function exchange(port, requests, timeoutMs) {
  return new Promise((resolve) => {
    const sock = net.connect(port, HOST);
    const replies = [];
    let buf = Buffer.alloc(0);
    let sent = false;
    let done = false;
    const finish = () => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      sock.destroy();
      resolve({ sent, replies });
    };
    const timer = setTimeout(finish, timeoutMs);
    sock.on('connect', () => {
      sent = true;
      sock.write(Buffer.concat(requests.map(encodeRequest)));
    });
    sock.on('data', (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      try {
        while (buf.length >= 4 && buf.length >= 4 + buf.readUInt32LE(0)) {
          const end = 4 + buf.readUInt32LE(0);
          replies.push(decode(buf.subarray(4, end), 0, 0));
          buf = buf.subarray(end);
        }
      } catch {
        finish();
      }
      if (replies.length >= requests.length) finish();
    });
    sock.on('error', finish);
    sock.on('close', finish);
  });
}

function scrape(port) {
  return new Promise((resolve) => {
    const req = http.get({ host: HOST, port, path: '/metrics', timeout: 1000 }, (res) => {
      let body = '';
      res.setEncoding('utf8');
      res.on('data', (d) => { body += d; });
      res.on('end', () => {
        const values = {};
        for (const line of body.split('\n')) {
          const m = /^(fluxdb_[a-z_]+) (\S+)$/.exec(line);
          if (m) values[m[1]] = Number(m[2]);
        }
        resolve(values);
      });
    });
    req.on('timeout', () => req.destroy());
    req.on('error', () => resolve(null));
  });
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const READS = new Set(['get', 'pttl', 'keys', 'zscore', 'zquery']);

class Cluster extends EventEmitter {
  constructor(log) {
    super();
    this.log = log;
    this.leader = 0;
    this.stopped = false;
    this.resetting = false;
    this.nodes = IDS.map((id) => ({
      id, proc: null, frozen: false, crashes: 0, installs: 0, stats: {}, restartTimer: null, thawTimer: null,
    }));
  }

  node(id) { return this.nodes.find((n) => n.id === id); }

  start() {
    this.wipe();
    for (const n of this.nodes) this.spawnNode(n);
    const poll = async () => {
      await this.poll().catch((e) => this.log('poll failed', e.message));
      if (!this.stopped) setTimeout(poll, 500);
    };
    poll();
  }

  wipe() {
    for (const id of IDS) fs.rmSync(path.join(DATA_DIR, `node${id}`), { recursive: true, force: true });
  }

  spawnNode(n) {
    if (this.stopped || n.proc) return;
    clearTimeout(n.restartTimer);
    const dir = path.join(DATA_DIR, `node${n.id}`);
    fs.mkdirSync(dir, { recursive: true });
    const child = spawn(SERVER_BIN, [
      '--port', String(clientPort(n.id)), '--data-dir', dir,
      '--metrics-port', String(metricsPort(n.id)),
      '--raft-id', String(n.id), '--raft-peers', PEERS,
      '--advertise', `${HOST}:${clientPort(n.id)}`,
      '--raft-tick-ms', TICK_MS, '--raft-snapshot-entries', SNAPSHOT_ENTRIES,
    ], { stdio: ['ignore', 'pipe', 'pipe'] });
    n.proc = child;
    n.frozen = false;
    n.installs = 0;
    const startedAt = Date.now();
    const relay = (d) => process.stdout.write(`[node${n.id}] ${d}`);
    child.stdout.on('data', relay);
    child.stderr.on('data', relay);

    const gone = (why) => {
      if (n.proc !== child) return;          // killed on purpose, already handled
      n.proc = null;
      n.stats = {};
      n.crashes = Date.now() - startedAt > 10_000 ? 0 : n.crashes + 1;
      this.emit('event', `node ${n.id} exited unexpectedly (${why})`);
      n.restartTimer = setTimeout(() => this.spawnNode(n), Math.min(30_000, 1000 * 2 ** n.crashes));
    };
    child.on('exit', (code, signal) => gone(signal || `code ${code}`));
    child.on('error', (e) => gone(e.message));
  }

  // SIGKILL also works on a stopped process
  killProcess(n) {
    clearTimeout(n.restartTimer);
    clearTimeout(n.thawTimer);
    const child = n.proc;
    n.proc = null;
    n.frozen = false;
    n.stats = {};
    if (child) child.kill('SIGKILL');
    return child;
  }

  kill(id) {
    const n = this.node(id);
    if (!n || !n.proc || this.resetting) return false;
    this.killProcess(n);
    if (this.leader === id) this.leader = 0;
    this.emit('event', `kill -9 node ${id} (restarts by itself in ${AUTO_RESTART_MS / 1000}s)`);
    n.restartTimer = setTimeout(() => this.restart(id), AUTO_RESTART_MS);
    return true;
  }

  restart(id) {
    const n = this.node(id);
    if (!n || n.proc || this.resetting) return false;
    this.emit('event', `restart node ${id} on its own data`);
    this.spawnNode(n);
    return true;
  }

  freeze(id) {
    const n = this.node(id);
    if (!n || !n.proc || n.frozen || this.resetting) return false;
    n.proc.kill('SIGSTOP');
    n.frozen = true;
    if (this.leader === id) this.leader = 0;
    this.emit('event', `freeze node ${id} with SIGSTOP (thaws in ${AUTO_THAW_MS / 1000}s)`);
    n.thawTimer = setTimeout(() => this.thaw(id), AUTO_THAW_MS);
    return true;
  }

  thaw(id) {
    const n = this.node(id);
    if (!n || !n.proc || !n.frozen) return false;
    clearTimeout(n.thawTimer);
    n.proc.kill('SIGCONT');
    n.frozen = false;
    this.emit('event', `thaw node ${id}`);
    return true;
  }

  heal() {
    for (const n of this.nodes) {
      if (n.frozen) this.thaw(n.id);
      else if (!n.proc) this.restart(n.id);
    }
  }

  async reset() {
    if (this.resetting) return;
    this.resetting = true;
    this.emit('event', 'scheduled reset: wiping all three nodes');
    const exits = this.nodes.map((n) => {
      const child = this.killProcess(n);
      return child && child.exitCode === null && child.signalCode === null
        ? new Promise((r) => child.once('exit', r)) : null;
    });
    await Promise.all(exits);
    this.leader = 0;
    this.wipe();
    for (const n of this.nodes) this.spawnNode(n);
    this.resetting = false;
  }

  stop() {
    this.stopped = true;
    for (const n of this.nodes) this.killProcess(n);
  }

  async poll() {
    await Promise.all(this.nodes.map(async (n) => {
      const child = n.proc;
      if (!child || n.frozen) return;
      const values = await scrape(metricsPort(n.id));
      if (n.proc !== child || n.frozen || !values) return;
      const installs = values.fluxdb_raft_snapshots_installed_total || 0;
      if (installs > n.installs) this.emit('event', `node ${n.id} was behind and received a snapshot`);
      n.installs = installs;
      n.stats = values;
    }));
    const leaders = this.nodes
      .filter((n) => n.proc && !n.frozen && n.stats.fluxdb_repl_is_leader === 1)
      .sort((a, b) => b.stats.fluxdb_raft_term - a.stats.fluxdb_raft_term);
    const leader = leaders.length ? leaders[0].id : 0;
    if (leader && leader !== this.leader) {
      this.emit('event', `node ${leader} is the leader for term ${leaders[0].stats.fluxdb_raft_term}`);
    }
    this.leader = leader;
    this.emit('state', this.state());
  }

  state() {
    return {
      leader: this.leader,
      nodes: this.nodes.map((n) => {
        let role = 'starting';
        if (!n.proc) role = 'down';
        else if (n.frozen) role = 'frozen';
        else if (n.id === this.leader) role = 'leader';
        else if (n.stats.fluxdb_raft_term !== undefined) {
          role = n.stats.fluxdb_repl_link_up === 1 ? 'follower' : 'no leader';
        }
        return {
          id: n.id,
          role,
          term: n.stats.fluxdb_raft_term,
          commit: n.stats.fluxdb_raft_commit_index,
          applied: n.stats.fluxdb_raft_applied_index,
          snapshot: n.stats.fluxdb_raft_snapshot_index,
          log: n.stats.fluxdb_raft_log_entries,
        };
      }),
    };
  }

  // Run one command. target 0 follows the leader like a well-behaved client;
  // a node id sends it there once and reports whatever comes back.
  async execute(tokens, target) {
    if (target) {
      const n = this.node(target);
      if (!n || !n.proc) return { node: target, text: '(error) that node is down', ok: false };
      const { replies } = await exchange(clientPort(target), [tokens], 2500);
      const text = replies.length ? replies[0].text
        : `(error) no reply from node ${target}${n.frozen ? ': it is frozen' : ''}`;
      return { node: target, text, ok: replies.length > 0 && replies[0].code === undefined };
    }
    const deadline = Date.now() + 5000;
    let hint = 0;
    while (Date.now() < deadline) {
      const id = hint || this.leader;
      hint = 0;
      const n = id && this.node(id);
      if (!n || !n.proc || n.frozen) { await sleep(100); continue; }
      const { sent, replies } = await exchange(clientPort(id), [tokens], 2000);
      const reply = replies[0];
      if (reply && reply.code !== 5 && reply.code !== 6) {
        return { node: id, text: reply.text, ok: reply.code === undefined };
      }
      if (!reply && sent && !READS.has(tokens[0])) {
        return { node: id, text: '(error) no reply: the write may or may not have happened', ok: false };
      }
      if (reply && reply.code === 5) {
        const m = /go to 127\.0\.0\.1:(\d+)$/.exec(reply.message);
        if (m) hint = IDS.find((i) => clientPort(i) === Number(m[1])) || 0;
      }
      await sleep(150);
    }
    return { node: 0, text: '(error) no leader: a majority of the 3 nodes must be running', ok: false };
  }

  // many writes at once, to make followers fall behind and snapshots happen
  async burst(count) {
    const id = this.leader;
    if (!id) return { node: 0, written: 0 };
    const stamp = String(Date.now());
    const cmds = Array.from({ length: count }, (_, i) => ['set', `burst:${i}`, stamp]);
    const { replies } = await exchange(clientPort(id), cmds, 8000);
    return { node: id, written: replies.filter((r) => r.code === undefined).length };
  }
}

module.exports = { Cluster };
