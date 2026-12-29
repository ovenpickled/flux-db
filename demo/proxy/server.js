'use strict';
// Web front end of the live demo: serves the page and relays commands and chaos
// actions from browsers to a 3-node cluster (cluster.js) over a WebSocket.

const fs = require('fs');
const http = require('http');
const net = require('net');
const path = require('path');
const WebSocket = require('ws');
const { Cluster } = require('./cluster');

const PORT = parseInt(process.env.PORT || '8080', 10);
const MAX_SESSIONS = parseInt(process.env.MAX_GLOBAL_CONNECTIONS || '20', 10);
const MAX_PER_IP = parseInt(process.env.MAX_CONNECTIONS_PER_IP || '3', 10);
const IDLE_MS = parseInt(process.env.IDLE_TIMEOUT_MS || String(5 * 60_000), 10);
const RESET_MS = parseInt(process.env.RESET_INTERVAL_MS || String(30 * 60_000), 10);
const RATE_WINDOW_MS = 10_000;
const RATE_MAX = 40;
const CHAOS_COOLDOWN_MS = 3000;
const BURST_COOLDOWN_MS = 10_000;
const BURST_SIZE = 500;
const MAX_LINE = 512;
const MAX_TOKEN = 256;
const MAX_QUEUED = 5;

const log = (...args) => console.log(new Date().toISOString(), ...args);

const COMMANDS = {
  get: [2, 'get <key>'],
  set: [3, 'set <key> <value>'],
  del: [2, 'del <key>'],
  append: [3, 'append <key> <value>'],
  pexpire: [3, 'pexpire <key> <ms>'],
  pttl: [2, 'pttl <key>'],
  keys: [1, 'keys'],
  zadd: [4, 'zadd <key> <score> <member>'],
  zrem: [3, 'zrem <key> <member>'],
  zscore: [3, 'zscore <key> <member>'],
  zquery: [6, 'zquery <key> <min_score> <min_member> <offset> <limit>'],
  role: [1, 'role'],
};
const HELP = [
  'Commands, sent to a real 3-node Raft cluster:',
  ...Object.values(COMMANDS).map(([, usage]) => `  ${usage}`),
  '',
  'Try: set greeting "hello world", kill the leader, then: get greeting',
].join('\n');

function tokenize(line) {
  const tokens = [];
  const re = /"((?:\\.|[^"\\])*)"?|(\S+)/g;
  let m;
  while ((m = re.exec(line)) !== null && tokens.length <= 8) {
    tokens.push(m[1] !== undefined ? m[1].replace(/\\(.)/g, '$1') : m[2]);
  }
  return tokens;
}

const cluster = new Cluster(log);
const sessions = new Set();
const perIp = new Map();
const events = [];
let lastChaos = 0;
let lastBurst = 0;
let nextReset = Date.now() + RESET_MS;

function broadcast(message) {
  const data = JSON.stringify(message);
  for (const s of sessions) s.sendRaw(data);
}

cluster.on('event', (text) => {
  const event = { type: 'event', at: Date.now(), text };
  events.push(event);
  if (events.length > 50) events.shift();
  log('event:', text);
  broadcast(event);
});
cluster.on('state', (state) => broadcast({ type: 'state', ...state, resetAt: nextReset }));

class Session {
  constructor(ws, ip) {
    this.ws = ws;
    this.ip = ip;
    this.times = [];
    this.queue = Promise.resolve();
    this.queued = 0;
    this.closed = false;
    sessions.add(this);
    perIp.set(ip, (perIp.get(ip) || 0) + 1);
    this.touch();
    ws.on('message', (data) => this.onMessage(data));
    ws.on('close', () => this.close());
    ws.on('error', () => this.close());
    this.send({ type: 'out', text: HELP, cls: 'sys' });
    for (const event of events) this.send(event);
    this.send({ type: 'state', ...cluster.state(), resetAt: nextReset });
  }

  sendRaw(data) {
    // a browser that stops reading must not make us buffer without limit
    if (this.ws.readyState === WebSocket.OPEN && this.ws.bufferedAmount < 1 << 20) this.ws.send(data);
  }

  send(message) { this.sendRaw(JSON.stringify(message)); }

  say(text, cls) { this.send({ type: 'out', text, cls }); }

  touch() {
    clearTimeout(this.idle);
    this.idle = setTimeout(() => {
      this.say('(closing idle connection)', 'sys');
      this.close();
    }, IDLE_MS);
  }

  limited() {
    const now = Date.now();
    this.times = this.times.filter((t) => now - t < RATE_WINDOW_MS);
    if (this.times.length >= RATE_MAX) return true;
    this.times.push(now);
    return false;
  }

  onMessage(data) {
    this.touch();
    let msg;
    try { msg = JSON.parse(data.toString('utf8')); } catch { return; }
    if (!msg || typeof msg !== 'object') return;
    if (this.limited()) { this.say('(rate limit exceeded, slow down a little)', 'sys'); return; }
    if (msg.type === 'cmd') this.command(msg);
    else if (msg.type === 'chaos') this.chaos(msg);
    else if (msg.type === 'burst') this.burst();
  }

  command({ line, target }) {
    if (typeof line !== 'string' || line.length > MAX_LINE) {
      this.say(`(error) line too long (max ${MAX_LINE})`, 'err');
      return;
    }
    const tokens = tokenize(line.trim());
    if (tokens.length === 0) return;
    const name = tokens[0].toLowerCase();
    if (name === 'help') { this.say(HELP, 'sys'); return; }
    if (!Object.hasOwn(COMMANDS, name)) { this.say(`(error) unknown command '${name}'. Type help.`, 'err'); return; }
    const [argc, usage] = COMMANDS[name];
    if (tokens.length !== argc) { this.say(`(error) usage: ${usage}`, 'err'); return; }
    if (tokens.some((t) => Buffer.byteLength(t) > MAX_TOKEN)) {
      this.say(`(error) argument too long (max ${MAX_TOKEN} bytes)`, 'err');
      return;
    }
    tokens[0] = name;
    const node = [1, 2, 3].includes(target) ? target : 0;
    if (this.queued >= MAX_QUEUED) { this.say('(still working on earlier commands)', 'sys'); return; }
    this.queued++;
    this.queue = this.queue.then(async () => {
      const result = await cluster.execute(tokens, node);
      this.say(result.text, result.ok ? undefined : 'err');
      if (result.node) this.say(`answered by node ${result.node}`, 'sys');
    }).catch((e) => {
      log('command failed', e.message);
      this.say('(error) could not run that command', 'err');
    }).finally(() => { this.queued--; });
  }

  chaos({ action, node }) {
    const now = Date.now();
    if (now - lastChaos < CHAOS_COOLDOWN_MS) {
      this.say('(the cluster is shared: wait a few seconds between actions)', 'sys');
      return;
    }
    let done = false;
    if (action === 'heal') { cluster.heal(); done = true; }
    else if (action === 'kill') done = cluster.kill(node);
    else if (action === 'freeze') done = cluster.freeze(node);
    else if (action === 'restart') done = cluster.thaw(node) || cluster.restart(node);
    if (done) lastChaos = now;
  }

  burst() {
    const now = Date.now();
    if (now - lastBurst < BURST_COOLDOWN_MS) {
      this.say('(someone just ran a burst: wait a few seconds)', 'sys');
      return;
    }
    lastBurst = now;
    cluster.burst(BURST_SIZE).then(({ node, written }) => {
      if (!node) this.say('(error) no leader to write to', 'err');
      else this.say(`${written} of ${BURST_SIZE} writes committed by node ${node}`, 'sys');
    }).catch((e) => log('burst failed', e.message));
  }

  close() {
    if (this.closed) return;
    this.closed = true;
    clearTimeout(this.idle);
    sessions.delete(this);
    const n = (perIp.get(this.ip) || 1) - 1;
    if (n <= 0) perIp.delete(this.ip); else perIp.set(this.ip, n);
    this.ws.close();
  }
}

// Render sits behind Cloudflare, which sets CF-Connecting-IP itself. The first
// X-Forwarded-For entry is written by the visitor and must not be trusted.
function clientIp(req) {
  const cf = req.headers['cf-connecting-ip'];
  if (process.env.RENDER && typeof cf === 'string' && net.isIP(cf)) return cf;
  return req.socket.remoteAddress;
}

function originAllowed(req) {
  const { origin } = req.headers;
  if (!origin) return true;
  const allow = (process.env.ALLOWED_ORIGINS || '').split(',').map((s) => s.trim()).filter(Boolean);
  if (allow.length) return allow.includes(origin);
  try { return new URL(origin).host === req.headers.host; } catch { return false; }
}

const PUBLIC = path.join(__dirname, '..', 'public');
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8' };
const HEADERS = {
  'Content-Security-Policy': "default-src 'self'; style-src 'self' https://fonts.googleapis.com; font-src https://fonts.gstatic.com; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; object-src 'none'",
  'X-Content-Type-Options': 'nosniff',
  'X-Frame-Options': 'DENY',
  'Referrer-Policy': 'no-referrer',
  'Permissions-Policy': 'geolocation=(), microphone=(), camera=()',
};

const server = http.createServer((req, res) => {
  let url = req.url.split('?')[0];
  // liveness of this process only: visitors killing nodes must not restart the container
  if (url === '/healthz') { res.writeHead(200); res.end('ok'); return; }
  if (url === '/') url = '/index.html';
  const file = path.join(PUBLIC, url);
  if (!file.startsWith(PUBLIC + path.sep)) { res.writeHead(400); res.end('bad request'); return; }
  fs.readFile(file, (err, data) => {
    if (err) { res.writeHead(404, HEADERS); res.end('not found'); return; }
    res.writeHead(200, { ...HEADERS, 'Content-Type': MIME[path.extname(file)] || 'application/octet-stream' });
    res.end(data);
  });
});

const wss = new WebSocket.Server({ noServer: true, maxPayload: 4096 });
server.on('upgrade', (req, socket, head) => {
  socket.on('error', () => socket.destroy());
  const ip = clientIp(req);
  let refuse = null;
  if (req.url !== '/ws' || !originAllowed(req)) refuse = '403 Forbidden';
  else if (sessions.size >= MAX_SESSIONS) refuse = '503 Service Unavailable';
  else if ((perIp.get(ip) || 0) >= MAX_PER_IP) refuse = '429 Too Many Requests';
  if (refuse) { socket.end(`HTTP/1.1 ${refuse}\r\nConnection: close\r\n\r\n`); return; }
  wss.handleUpgrade(req, socket, head, (ws) => new Session(ws, ip));
});

cluster.start();
setInterval(() => {
  nextReset = Date.now() + RESET_MS;
  cluster.reset().catch((e) => log('reset failed', e.message));
}, RESET_MS);
server.listen(PORT, () => log(`listening on :${PORT}`));

function shutdown() {
  cluster.stop();
  process.exit(0);
}
process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
