'use strict';
// Decoration and the cluster diagram, all drawn on canvas: the diamond matrix and
// the cube of bits from the Flux DB banner, plus the live topology.
(function () {
  const still = window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  const NEON = '#3dff2a';
  const COLORS = { leader: NEON, follower: '#4fd8c4', 'no leader': '#ffc14d', starting: '#ffc14d', frozen: '#7cc4ff', down: '#ff5d5d' };
  const FONT = '"Fira Code", ui-monospace, Menlo, Consolas, monospace';
  const bit = () => (Math.random() < 0.5 ? '0' : '1');

  function fit(canvas) {
    const ratio = Math.min(window.devicePixelRatio || 1, 2);
    const w = canvas.clientWidth;
    const h = canvas.clientHeight;
    if (canvas.width !== Math.round(w * ratio) || canvas.height !== Math.round(h * ratio)) {
      canvas.width = Math.round(w * ratio);
      canvas.height = Math.round(h * ratio);
    }
    const ctx = canvas.getContext('2d');
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
    ctx.clearRect(0, 0, w, h);
    return { ctx, w, h, ratio };
  }

  // ---- background: columns of pulsing diamonds -------------------------------
  const rain = document.getElementById('rain');
  const columns = Array.from({ length: 160 }, () => ({
    strength: Math.random() < 0.45 ? Math.random() : 0.08,
    phase: Math.random() * 7,
    speed: 0.6 + Math.random(),
  }));

  function drawRain(t) {
    const { ctx, w, h } = fit(rain);
    const step = 24;
    ctx.fillStyle = NEON;
    for (let c = 0; c * step < w && c < columns.length; c++) {
      const col = columns[c];
      for (let r = 0; r * step < h; r++) {
        const wave = Math.sin(r * 0.33 - t * col.speed + col.phase);
        const size = 1.2 + Math.max(0, wave) * 5 * col.strength;
        ctx.globalAlpha = 0.03 + Math.max(0, wave) * 0.17 * col.strength;
        const x = c * step + 12;
        const y = r * step + 12;
        ctx.beginPath();
        ctx.moveTo(x, y - size);
        ctx.lineTo(x + size, y);
        ctx.lineTo(x, y + size);
        ctx.lineTo(x - size, y);
        ctx.fill();
      }
    }
  }

  // ---- isometric cube of bits -------------------------------------------------
  const COS = Math.cos(Math.PI / 6);
  const makeBits = (n) => Array.from({ length: n * n * 3 }, bit);

  // (cx, cy) is the centre of the cube, a the length of one edge
  function cube(ctx, ratio, cx, cy, a, n, bits, color, glow) {
    const u = [COS * a, 0.5 * a];
    const v = [-COS * a, 0.5 * a];
    const top = [cx, cy - a];
    const faces = [
      { o: top, x: u, y: v, alpha: 1 },
      { o: [top[0] + v[0], top[1] + v[1]], x: u, y: [0, a], alpha: 0.55 },
      { o: [cx, cy], x: [-v[0], -v[1]], y: [0, a], alpha: 0.8 },
    ];
    faces.forEach((face, f) => {
      const k = ratio / (n * 10);
      ctx.save();
      ctx.setTransform(face.x[0] * k, face.x[1] * k, face.y[0] * k, face.y[1] * k,
        face.o[0] * ratio, face.o[1] * ratio);
      ctx.fillStyle = color;
      ctx.globalAlpha = face.alpha * 0.07;
      ctx.fillRect(0, 0, n * 10, n * 10);
      ctx.globalAlpha = face.alpha;
      ctx.font = `700 9px ${FONT}`;
      ctx.textAlign = 'center';
      ctx.textBaseline = 'middle';
      ctx.shadowColor = color;
      ctx.shadowBlur = glow;
      for (let i = 0; i < n; i++) {
        for (let j = 0; j < n; j++) ctx.fillText(bits[f * n * n + i * n + j], i * 10 + 5, j * 10 + 5);
      }
      ctx.restore();
    });
  }

  const hero = document.getElementById('cube');
  const heroBits = makeBits(8);

  function drawHero() {
    const { ctx, w, h, ratio } = fit(hero);
    for (let i = 0; i < 6; i++) heroBits[Math.floor(Math.random() * heroBits.length)] = bit();
    const a = Math.min(h / 2.15, w / (2 * COS * 1.1));
    cube(ctx, ratio, w / 2, h / 2, a, 8, heroBits, NEON, 4);
  }

  // ---- live topology ------------------------------------------------------------
  const topo = document.getElementById('topology');
  const nodeBits = [1, 2, 3].map(() => makeBits(4));
  let state = { leader: 0, nodes: [1, 2, 3].map((id) => ({ id, role: 'starting' })) };
  let packets = [];
  let lastSend = 0;
  let surge = 0;

  const alive = (n) => n.role !== 'down' && n.role !== 'frozen';
  const PLACE = [[0.5, 0.25], [0.18, 0.7], [0.82, 0.7]];

  function emit(now) {
    const up = state.nodes.filter(alive);
    if (up.length < 2) return;
    const leader = up.find((n) => n.id === state.leader);
    const from = leader || up[Math.floor(Math.random() * up.length)];
    for (const to of up) {
      if (to.id === from.id) continue;
      const color = leader ? NEON : '#ffc14d';
      packets.push({ from: from.id, to: to.id, born: now, color, size: 3 });
      if (leader) packets.push({ from: to.id, to: from.id, born: now + 550, color: '#4fd8c4', size: 2 });
    }
  }

  function drawTopology(now) {
    const { ctx, w, h, ratio } = fit(topo);
    const edge = Math.max(24, Math.min(46, w / 13));
    const at = PLACE.map(([x, y]) => [x * w, y * h]);

    ctx.lineWidth = 1.5;
    for (const [i, j] of [[0, 1], [0, 2], [1, 2]]) {
      const a = state.nodes[i];
      const b = state.nodes[j];
      const broken = !alive(a) || !alive(b);
      const main = !broken && (a.id === state.leader || b.id === state.leader);
      ctx.setLineDash(broken ? [3, 7] : []);
      ctx.strokeStyle = broken ? '#ff5d5d' : NEON;
      ctx.globalAlpha = broken ? 0.3 : main ? 0.4 : 0.12;
      ctx.beginPath();
      ctx.moveTo(...at[i]);
      ctx.lineTo(...at[j]);
      ctx.stroke();
    }
    ctx.setLineDash([]);

    if (!still && now - lastSend > (surge > now ? 130 : 800)) {
      lastSend = now;
      emit(now);
    }
    packets = packets.filter((p) => now - p.born < 700);
    for (const p of packets) {
      const k = (now - p.born) / 700;
      if (k < 0 || !alive(state.nodes[p.from - 1]) || !alive(state.nodes[p.to - 1])) continue;
      const a = at[p.from - 1];
      const b = at[p.to - 1];
      ctx.globalAlpha = 1;
      ctx.fillStyle = p.color;
      ctx.shadowColor = p.color;
      ctx.shadowBlur = 10;
      ctx.fillRect(a[0] + (b[0] - a[0]) * k - p.size, a[1] + (b[1] - a[1]) * k - p.size, p.size * 2, p.size * 2);
      ctx.shadowBlur = 0;
    }

    state.nodes.forEach((node, i) => {
      const [x, y] = at[i];
      const color = COLORS[node.role] || COLORS.starting;
      ctx.globalAlpha = 1;
      ctx.fillStyle = '#0b0f12';
      ctx.beginPath();
      ctx.arc(x, y, edge * 1.08, 0, Math.PI * 2);
      ctx.fill();
      if (node.role === 'leader') {
        const pulse = still ? 0 : (now % 1600) / 1600;
        ctx.strokeStyle = color;
        ctx.globalAlpha = 0.6 * (1 - pulse);
        ctx.beginPath();
        ctx.arc(x, y, edge * (1.1 + pulse * 0.5), 0, Math.PI * 2);
        ctx.stroke();
        ctx.globalAlpha = 1;
      }
      if (alive(node) && !still && Math.random() < 0.3) nodeBits[i][Math.floor(Math.random() * 48)] = bit();
      cube(ctx, ratio, x, y, edge * (node.role === 'down' ? 0.75 : 0.95), 4, nodeBits[i], color,
        node.role === 'leader' ? 8 : 0);
      ctx.globalAlpha = 1;
      ctx.fillStyle = color;
      ctx.textAlign = 'center';
      ctx.textBaseline = 'top';
      ctx.font = `500 ${w < 420 ? 11 : 13}px ${FONT}`;
      ctx.fillText(`node ${node.id} · ${node.role}`, x, y + edge * 1.2);
    });
  }

  // one loop; requestAnimationFrame already pauses in hidden tabs
  let lastRain = 0;
  let lastHero = 0;
  function frame(now) {
    if (now - lastRain > 80) { lastRain = now; drawRain(now / 1000); }
    if (now - lastHero > 140) { lastHero = now; drawHero(); }
    drawTopology(now);
    requestAnimationFrame(frame);
  }
  function drawStill() { drawRain(2); drawHero(); drawTopology(0); }

  if (still) {
    drawStill();
    window.addEventListener('resize', drawStill);
  } else {
    requestAnimationFrame(frame);
  }

  window.FluxViz = {
    update(next) { state = next; if (still) drawTopology(0); },
    surge() { surge = performance.now() + 1500; },
  };
})();
