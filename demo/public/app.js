(function () {
  'use strict';

  const $ = (id) => document.getElementById(id);
  const output = $('output');
  const input = $('cmd-input');
  const history = [];
  let historyIdx = 0;
  let leader = 0;
  let ws;
  let delay = 1000;

  function el(tag, cls, text) {
    const node = document.createElement(tag);
    if (cls) node.className = cls;
    if (text !== undefined) node.textContent = text;
    return node;
  }

  function print(text, cls) {
    for (const line of String(text).split('\n')) {
      output.appendChild(el('div', cls ? `line-${cls}` : '', line));
    }
    while (output.childElementCount > 500) output.firstChild.remove();
    output.scrollTop = output.scrollHeight;
  }

  function send(message) {
    if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(message));
    else print('(not connected yet)', 'sys');
  }

  // one card per node, built once and then updated, so buttons stay clickable
  const FIELDS = [['term', 'term'], ['commit', 'committed'], ['applied', 'applied'], ['snapshot', 'snapshot at'], ['log', 'log entries']];
  const cards = [1, 2, 3].map((id) => {
    const card = el('article', 'node');
    const head = el('div', 'node-head');
    const role = el('span', 'role', 'starting');
    head.append(el('h3', '', `node ${id}`), role);
    const list = el('dl');
    const values = {};
    for (const [key, label] of FIELDS) {
      values[key] = el('dd', '', '-');
      list.append(el('dt', '', label), values[key]);
    }
    const buttons = el('div', 'node-buttons');
    const make = (label, action) => {
      const b = el('button', '', label);
      b.addEventListener('click', () => send({ type: 'chaos', action, node: id }));
      buttons.append(b);
      return b;
    };
    const kill = make('kill -9', 'kill');
    const freeze = make('freeze', 'freeze');
    const restart = make('restart', 'restart');
    card.append(head, list, buttons);
    $('nodes').append(card);
    return { card, role, values, kill, freeze, restart };
  });

  function render(state) {
    leader = state.leader;
    for (const node of state.nodes) {
      const c = cards[node.id - 1];
      c.card.className = `node is-${node.role.replace(' ', '-')}`;
      c.role.textContent = node.role;
      for (const [key] of FIELDS) c.values[key].textContent = node[key] === undefined ? '-' : node[key];
      const stopped = node.role === 'down' || node.role === 'frozen';
      c.kill.disabled = node.role === 'down';
      c.freeze.disabled = stopped;
      c.restart.disabled = !stopped;
      c.restart.textContent = node.role === 'frozen' ? 'thaw' : 'restart';
    }
    $('kill-leader').disabled = !leader;
    $('freeze-leader').disabled = !leader;
    const left = Math.max(0, Math.round((state.resetAt - Date.now()) / 60000));
    $('reset-in').textContent = `data resets in about ${left} min`;
  }

  function addEvent(event) {
    const box = $('events');
    box.appendChild(el('div', '', `${new Date(event.at).toLocaleTimeString()}  ${event.text}`));
    while (box.childElementCount > 100) box.firstChild.remove();
    box.scrollTop = box.scrollHeight;
  }

  function connect() {
    const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
    ws = new WebSocket(`${proto}//${location.host}/ws`);
    ws.onopen = () => {
      delay = 1000;
      $('events').textContent = '';   // the server replays recent events
      print('(connected)', 'sys');
    };
    ws.onmessage = (ev) => {
      let msg;
      try { msg = JSON.parse(ev.data); } catch { return; }
      if (msg.type === 'state') render(msg);
      else if (msg.type === 'event') addEvent(msg);
      else if (msg.type === 'out') print(msg.text, msg.cls);
    };
    ws.onclose = () => {
      print('(disconnected, reconnecting...)', 'sys');
      setTimeout(connect, delay);
      delay = Math.min(15000, delay * 2);
    };
  }

  $('kill-leader').addEventListener('click', () => send({ type: 'chaos', action: 'kill', node: leader }));
  $('freeze-leader').addEventListener('click', () => send({ type: 'chaos', action: 'freeze', node: leader }));
  $('heal').addEventListener('click', () => send({ type: 'chaos', action: 'heal' }));
  $('burst').addEventListener('click', () => send({ type: 'burst' }));

  input.addEventListener('keydown', (e) => {
    if (e.key === 'Enter') {
      const line = input.value.trim();
      input.value = '';
      if (!line) return;
      history.push(line);
      historyIdx = history.length;
      if (line === 'clear' || line === 'cls') { output.textContent = ''; return; }
      const target = Number($('target').value);
      print(`> ${line}${target ? `   (to node ${target})` : ''}`, 'cmd');
      send({ type: 'cmd', line, target });
    } else if (e.key === 'ArrowUp' || e.key === 'ArrowDown') {
      e.preventDefault();
      historyIdx = Math.max(0, Math.min(history.length, historyIdx + (e.key === 'ArrowUp' ? -1 : 1)));
      input.value = history[historyIdx] || '';
    }
  });

  connect();
})();
