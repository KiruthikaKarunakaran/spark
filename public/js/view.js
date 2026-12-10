// Draws the cluster and the job DAG as SVG from a step's state, and animates messages between components.

const NS = 'http://www.w3.org/2000/svg';
export const STAGE_COLORS = ['#f97316', '#2563eb', '#db2777', '#059669', '#7c3aed', '#dc2626', '#0891b2', '#ca8a04'];
const stageColor = (id) => STAGE_COLORS[id % STAGE_COLORS.length];

function el(tag, attrs = {}, parent) {
  const e = document.createElementNS(NS, tag);
  for (const [k, v] of Object.entries(attrs)) if (v !== undefined && v !== null) e.setAttribute(k, v);
  if (parent) parent.appendChild(e);
  return e;
}
function text(parent, x, y, str, cls, attrs = {}) {
  // CSS classes would override a fill attribute, so pass fill as an inline style.
  const { fill, ...rest } = attrs;
  const t = el('text', { x, y, class: cls, style: fill ? `fill: ${fill}` : undefined, ...rest }, parent);
  t.textContent = str;
  return t;
}
const clip = (s, n) => (s.length > n ? s.slice(0, n - 1) + '…' : s);

// ---------- Cluster ----------

export function clusterLayout(W, C) {
  const H = Math.max(600, W * 175 + 40);
  const boxes = {};
  boxes.driver = { x: 16, y: 16, w: 300, h: H - 32 };
  const inner = ['code', 'sc', 'dag', 'ts', 'results'];
  const top = 66, gap = 12, ih = (H - 32 - (top - 16) - 16 - gap * (inner.length - 1)) / inner.length;
  inner.forEach((id, i) => { boxes[id] = { x: 32, y: top + i * (ih + gap), w: 268, h: ih }; });
  boxes.cm = { x: 380, y: 16, w: 240, h: 122 };
  boxes.storage = { x: 380, y: H - 146, w: 240, h: 130 };
  const wh = (H - 32 - (W - 1) * 14) / W;
  for (let w = 0; w < W; w++) {
    boxes[`worker${w}`] = { x: 684, y: 16 + w * (wh + 14), w: 300, h: wh };
    boxes[`exec${w}`] = { x: 698, y: 16 + w * (wh + 14) + 34, w: 272, h: wh - 46 };
  }
  return { H, boxes, W, C };
}

const INNER_TEXT = {
  code: ['Your program', 'main(): transformations and actions'],
  sc: ['SparkSession / SparkContext', 'connection to the cluster'],
  dag: ['DAG scheduler', 'splits jobs into stages'],
  ts: ['Task scheduler', 'sends tasks to executor cores'],
  results: ['Results', 'answers that come back to the driver'],
};

// What a component is doing when the step does not say otherwise.
function defaultDoing(id, state, W, C) {
  const ready = state.executors.filter((e) => e === 'ready').length;
  if (id === 'code') return state.busy ? 'blocked on an action, waiting' : state.lineage.length ? 'running your code' : 'not started';
  if (id === 'sc') return ready ? `connected to ${ready} executor${ready > 1 ? 's' : ''}` : 'not connected';
  if (id === 'dag') return state.busy && state.dag ? `tracking job ${state.dag.job}` : 'idle, no job';
  if (id === 'ts') return state.slots.some((r) => r?.some((t) => t?.status === 'running')) ? 'watching running tasks' : 'idle, no tasks queued';
  if (id === 'results') return state.driverNote ? `last job: ${state.driverNote}` : 'nothing received yet';
  if (id === 'cm') return ready ? `${ready * C} of ${W * C} cores in use by this app` : `${W * C} cores free`;
  if (id === 'storage') return state.output.length ? 'holding input and output files' : 'holding the input files';
  if (id.startsWith('worker')) {
    const s = state.executors[+id.slice(6)];
    return s === 'none' ? 'idle machine' : `hosts executor ${+id.slice(6) + 1}`;
  }
  if (id.startsWith('exec')) {
    const w = +id.slice(4), s = state.executors[w];
    if (s === 'none') return 'not started';
    if (s === 'launching') return 'starting JVM…';
    if (state.slots[w]?.some((t) => t?.status === 'running')) return 'running tasks';
    return state.cache[w].length || state.shuffle[w].length ? 'idle, keeping data for later jobs' : 'idle, waiting for tasks';
  }
  return '';
}

let cycleTimer = null;

// opts: { prev: previous step state, taskMs: how long running tasks animate, speed }
export function renderCluster(svg, layout, state, opts = {}) {
  const { H, boxes, W, C } = layout;
  const prev = opts.prev;
  clearInterval(cycleTimer);
  svg.setAttribute('viewBox', `0 0 1000 ${H}`);
  svg.replaceChildren();
  const active = new Set(state.active);
  const doing = state.doing ?? {};
  const comp = (id, cls = '') => el('g', { class: `comp ${cls} ${active.has(id) ? 'active' : ''}`, 'data-id': id }, svg);
  const status = (g, id, x, y, maxChars, anchor = 'start') => {
    const now = doing[id];
    const str = clip(now ?? defaultDoing(id, state, W, C), maxChars);
    // Right-aligned statuses put the dot after the text, so its width does not matter.
    el('circle', { cx: anchor === 'end' ? x - 4 : x + 4, cy: y - 4, r: 4, class: now ? 'dot live' : 'dot' }, g);
    const t = text(g, anchor === 'end' ? x - 13 : x + 13, y, str, now ? 'doing live' : 'doing', { 'text-anchor': anchor });
    el('title', {}, t).textContent = now ?? defaultDoing(id, state, W, C);
  };

  // Driver
  const d = boxes.driver;
  const gd = comp('driver');
  el('rect', { x: d.x, y: d.y, width: d.w, height: d.h, rx: 14, class: 'box region', style: 'stroke: var(--driver)' }, gd);
  text(gd, d.x + 16, d.y + 26, 'Driver', 'title', { fill: 'var(--driver)' });
  text(gd, d.x + 16, d.y + 43, 'one process, runs your main program', 'sub');
  for (const id of Object.keys(INNER_TEXT)) {
    const b = boxes[id];
    const g = comp(id);
    el('rect', { x: b.x, y: b.y, width: b.w, height: b.h, rx: 9, class: 'box', style: 'stroke: #93c5fd' }, g);
    text(g, b.x + 12, b.y + 20, INNER_TEXT[id][0], 'lbl');
    text(g, b.x + 12, b.y + 36, INNER_TEXT[id][1], 'small');
    status(g, id, b.x + 8, b.y + b.h - 11, 44);
    if (id === 'results' && state.resultsIn) {
      // One bar per partition result received; new ones pop in.
      const before = prev && prev.busy ? prev.resultsIn : 0;
      for (let i = 0; i < Math.min(state.resultsIn, 16); i++) {
        el('rect', { x: b.x + 160 + (i % 8) * 13, y: b.y + 10 + Math.floor(i / 8) * 12, width: 10, height: 9, rx: 2, class: i >= before ? 'pop' : '', style: `fill: var(--exec); animation-delay: ${(i - before) * 60}ms` }, g);
      }
    }
    if (id === 'code' && state.busy) {
      // The flip animation sets transform, so position with an outer group.
      const hg = el('g', { class: 'hourglass' }, el('g', { transform: `translate(${b.x + b.w - 22}, ${b.y + 18})` }, g));
      el('path', { d: 'M-6,-8 H6 L0,0 L6,8 H-6 L0,0 Z', style: 'fill: #fde68a; stroke: #b45309; stroke-width: 1.5' }, hg);
    }
  }

  // Cluster manager with a core meter.
  const c = boxes.cm;
  const gc = comp('cm');
  el('rect', { x: c.x, y: c.y, width: c.w, height: c.h, rx: 12, class: 'box', style: 'stroke: var(--cm)' }, gc);
  text(gc, c.x + 14, c.y + 26, 'Cluster manager', 'title', { fill: 'var(--cm)' });
  text(gc, c.x + 14, c.y + 44, 'YARN / Kubernetes / Standalone', 'sub');
  const total = W * C, cw = Math.min(16, (c.w - 28 - (total - 1) * 3) / total);
  for (let w = 0; w < W; w++) for (let k = 0; k < C; k++) {
    const i = w * C + k, used = state.executors[w] !== 'none';
    const wasUsed = prev ? prev.executors[w] !== 'none' : used;
    el('rect', { x: c.x + 14 + i * (cw + 3), y: c.y + 56, width: cw, height: 16, rx: 3, class: used && !wasUsed ? 'pop' : '', style: `fill: ${used ? 'var(--cm)' : '#ede9fe'}; stroke: var(--cm); stroke-width: 1; animation-delay: ${i * 50}ms` }, gc);
  }
  text(gc, c.x + 14, c.y + 88, `cluster cores (${total})`, 'small');
  status(gc, 'cm', c.x + 10, c.y + c.h - 12, 38);

  // Storage
  const s = boxes.storage;
  const gs = comp('storage');
  el('rect', { x: s.x, y: s.y, width: s.w, height: s.h, rx: 12, class: 'box', style: 'stroke: var(--storage)' }, gs);
  text(gs, s.x + 14, s.y + 24, 'Distributed storage', 'title', { fill: 'var(--storage)' });
  text(gs, s.x + 14, s.y + 42, 'HDFS / S3: input and output files', 'sub');
  status(gs, 'storage', s.x + 10, s.y + 62, 38);
  for (let i = 0; i < 4; i++) el('rect', { x: s.x + 14 + i * 22, y: s.y + 74, width: 16, height: 20, rx: 2, class: doing.storage === 'serving input blocks' ? 'blink' : '', style: `fill: #cbd5e1; animation-delay: ${i * 150}ms` }, gs);
  text(gs, s.x + 108, s.y + 89, 'input blocks', 'small');
  if (state.output.length) {
    const before = prev?.output.length ?? 0;
    state.output.slice(0, 6).forEach((_, i) => el('rect', { x: s.x + 14 + i * 22, y: s.y + 100, width: 16, height: 20, rx: 2, class: i >= before ? 'pop' : '', style: 'fill: var(--storage)' }, gs));
    text(gs, s.x + 14 + Math.min(state.output.length, 6) * 22 + 4, s.y + 115, `${state.output.length} output part${state.output.length > 1 ? 's' : ''}`, 'small', { fill: 'var(--ink)' });
  }

  // Current job progress, between the cluster manager and storage.
  {
    const x = 380, y = boxes.cm.y + boxes.cm.h + 14, w = 240, h = boxes.storage.y - 14 - y;
    const gj = el('g', {}, svg);
    el('rect', { x, y, width: w, height: h, rx: 12, class: 'box', style: 'fill: #fffbeb; stroke: #fcd34d; stroke-dasharray: 5 4' }, gj);
    if (!state.dag) {
      text(gj, x + 14, y + 24, state.jobsDone ? `${state.jobsDone} job${state.jobsDone > 1 ? 's' : ''} finished` : 'No job running', 'lbl', { fill: '#92400e' });
      const lines = state.lineage.length
        ? ['Transformations only build the plan.', 'An action will start a job here.']
        : ['Each action you call becomes a job.', 'Its stages and tasks show up here.'];
      lines.forEach((l, i) => text(gj, x + 14, y + 46 + i * 16, l, 'small'));
    } else {
      const sids = state.dag.stages;
      const done = sids.reduce((a, id) => a + (state.taskStatus[id] ?? []).filter((t) => t === 'done').length, 0);
      const all = sids.filter((id) => state.stageStatus[id] !== 'skipped').reduce((a, id) => a + (state.taskStatus[id] ?? []).length, 0);
      text(gj, x + 14, y + 24, `Job ${state.dag.job}`, 'lbl', { fill: '#92400e' });
      text(gj, x + w - 14, y + 24, `${done} / ${all} tasks done`, 'small', { 'text-anchor': 'end', fill: 'var(--ink)' });
      const rowH = Math.min(46, (h - 40) / sids.length);
      sids.forEach((sid, i) => {
        const ry = y + 36 + i * rowH;
        const st = state.stageStatus[sid] ?? 'waiting', tasks = state.taskStatus[sid] ?? [];
        const icon = { done: '✓', running: '▶', waiting: '…', skipped: '↷' }[st];
        const ops = (opts.stages?.[sid]?.nodes ?? []).map((id) => opts.nodes?.[id]?.op).filter(Boolean).join(' → ');
        text(gj, x + 14, ry + 12, `${icon} Stage ${sid}`, 'small', { fill: st === 'skipped' ? '#9ca3af' : stageColor(sid), 'font-weight': 700 });
        text(gj, x + 82, ry + 12, clip(st === 'skipped' ? 'skipped, output reused' : ops, 26), 'small');
        if (rowH >= 26) {
          const bw = w - 28, n = Math.max(tasks.length, 1), cw2 = bw / n;
          tasks.forEach((t, k) => el('rect', { x: x + 14 + k * cw2, y: ry + 18, width: Math.max(1, cw2 - 2), height: 7, rx: 2, class: `task-sq ${st === 'skipped' ? 'pending' : t}` }, gj));
        }
        if (i < sids.length - 1 && rowH >= 40) text(gj, x + w / 2, ry + rowH - 4, '↓', 'small', { 'text-anchor': 'middle' });
      });
    }
  }

  // Workers and executors
  const cycling = [];
  for (let w = 0; w < W; w++) {
    const b = boxes[`worker${w}`];
    const gw = comp(`worker${w}`);
    el('rect', { x: b.x, y: b.y, width: b.w, height: b.h, rx: 12, class: 'box region', style: 'stroke: #94a3b8' }, gw);
    // Server icon
    el('rect', { x: b.x + 12, y: b.y + 10, width: 14, height: 16, rx: 2, style: 'fill: #e2e8f0; stroke: #64748b' }, gw);
    el('line', { x1: b.x + 15, x2: b.x + 23, y1: b.y + 15, y2: b.y + 15, style: 'stroke: #64748b' }, gw);
    el('line', { x1: b.x + 15, x2: b.x + 23, y1: b.y + 20, y2: b.y + 20, style: 'stroke: #64748b' }, gw);
    text(gw, b.x + 32, b.y + 22, `Worker ${w + 1}`, 'lbl');
    status(gw, `worker${w}`, b.x + b.w - 12, b.y + 22, 30, 'end');

    const st = state.executors[w];
    const e = boxes[`exec${w}`];
    const launched = prev && prev.executors[w] === 'none' && st !== 'none';
    const ge = comp(`exec${w}`, `${st === 'none' ? 'off' : ''} ${launched ? 'pop' : ''}`);
    el('rect', { x: e.x, y: e.y, width: e.w, height: e.h, rx: 9, class: `box ${st === 'launching' ? 'ants' : ''}`, style: 'stroke: var(--exec)' }, ge);
    const running = state.slots[w]?.some((t) => t?.status === 'running');
    // Gear icon, spins while tasks run.
    const gear = el('g', { transform: `translate(${e.x + 16}, ${e.y + 13})` }, ge);
    const gi = el('g', { class: running ? 'gear spin' : 'gear' }, gear);
    el('circle', { r: 6, style: 'fill: none; stroke: var(--exec); stroke-width: 4; stroke-dasharray: 2.6 2.1' }, gi);
    el('circle', { r: 3.2, style: 'fill: white; stroke: var(--exec); stroke-width: 1.5' }, gi);
    text(ge, e.x + 28, e.y + 17, `Executor ${w + 1}`, 'lbl', { fill: 'var(--exec)' });
    text(ge, e.x + e.w - 10, e.y + 17, `${C} core${C > 1 ? 's' : ''} = ${C} task slot${C > 1 ? 's' : ''}`, 'small', { 'text-anchor': 'end' });

    // Task slots
    const slotW = Math.min(64, (e.w - 20 - (C - 1) * 8) / C), slotH = 38;
    for (let k = 0; k < C; k++) {
      const x = e.x + 10 + k * (slotW + 8), y = e.y + 25;
      const t = state.slots[w]?.[k];
      if (t) {
        const done = t.status === 'done';
        el('rect', { x, y, width: slotW, height: slotH, rx: 5, class: `slot filled ${done ? 'done' : 'pop'}`, style: `fill: ${done ? '#dcfce7' : stageColor(t.stage)}; stroke: ${done ? 'var(--cache)' : stageColor(t.stage)}` }, ge);
        const fs = slotW < 50 ? 9 : 11;
        text(ge, x + slotW / 2, y + 14, done ? `✓ ${t.stage}.${t.part}` : `task ${t.stage}.${t.part}`, 'small', { 'text-anchor': 'middle', fill: done ? '#166534' : 'white', 'font-weight': 700, 'font-size': fs });
        if (!done) {
          const op = text(ge, x + slotW / 2, y + 26, clip(t.ops[0], 9), 'small', { 'text-anchor': 'middle', fill: 'white', 'font-size': 9 });
          cycling.push({ el: op, ops: t.ops, i: 0 });
          el('rect', { x: x + 4, y: y + slotH - 7, width: slotW - 8, height: 3, rx: 1.5, style: 'fill: rgba(255,255,255,.35)' }, ge);
          el('rect', { x: x + 4, y: y + slotH - 7, width: slotW - 8, height: 3, rx: 1.5, class: 'prog', style: `fill: white; animation-duration: ${opts.taskMs ?? 3000}ms` }, ge);
        } else {
          text(ge, x + slotW / 2, y + 28, 'finished', 'small', { 'text-anchor': 'middle', fill: '#166534', 'font-size': 9 });
        }
      } else {
        el('rect', { x, y, width: slotW, height: slotH, rx: 5, class: 'slot' }, ge);
        text(ge, x + slotW / 2, y + slotH / 2 + 4, 'free core', 'small', { 'text-anchor': 'middle', 'font-size': 10 });
      }
    }
    // Memory and disk rows
    const rowY = e.y + 25 + slotH + 8;
    const chips = (items, before, y, color, label) => {
      text(ge, e.x + 10, y + 9, label, 'small');
      const max = 8;
      items.slice(0, max).forEach((it, i) => {
        const r = el('rect', { x: e.x + 102 + i * 18, y, width: 14, height: 11, rx: 2, class: i >= before ? 'pop' : '', style: `fill: ${color}; animation-delay: ${(i - before) * 70}ms` }, ge);
        el('title', {}, r).textContent = it;
      });
      if (items.length > max) text(ge, e.x + 102 + max * 18, y + 9, `+${items.length - max}`, 'small');
    };
    chips(state.cache[w], prev?.cache[w]?.length ?? state.cache[w].length, rowY, 'var(--cache)', 'memory cache');
    chips(state.shuffle[w], prev?.shuffle[w]?.length ?? state.shuffle[w].length, rowY + 15, 'var(--shuffle)', 'local disk');
    status(ge, `exec${w}`, e.x + 6, e.y + e.h - 9, 40);
  }

  if (cycling.length) {
    const every = 650 / (opts.speed ?? 1);
    cycleTimer = setInterval(() => {
      if (!cycling[0].el.isConnected) return clearInterval(cycleTimer);
      for (const c of cycling) { c.i = (c.i + 1) % c.ops.length; c.el.textContent = clip(c.ops[c.i], 9); }
    }, every);
  }
}

function center(b) { return { x: b.x + b.w / 2, y: b.y + b.h / 2 }; }
// Point on the box edge in the direction of a target point.
function edgePoint(b, to) {
  const c = center(b), dx = to.x - c.x, dy = to.y - c.y;
  if (!dx && !dy) return c;
  const sx = dx ? (b.w / 2) / Math.abs(dx) : Infinity, sy = dy ? (b.h / 2) / Math.abs(dy) : Infinity;
  const s = Math.min(sx, sy);
  return { x: c.x + dx * s, y: c.y + dy * s };
}

const INSIDE_DRIVER = new Set(['code', 'sc', 'dag', 'ts', 'results']);

function packetPath(layout, from, to) {
  const A = layout.boxes[from], B = layout.boxes[to];
  if (INSIDE_DRIVER.has(from) && INSIDE_DRIVER.has(to)) {
    // Travel along the left margin of the driver.
    const p0 = { x: A.x, y: A.y + A.h / 2 }, p1 = { x: B.x, y: B.y + B.h / 2 };
    return { p0, p1, ctrl: { x: A.x - 30 - Math.abs(p1.y - p0.y) * 0.08, y: (p0.y + p1.y) / 2 } };
  }
  if (from.startsWith('exec') && to.startsWith('exec')) {
    const p0 = { x: A.x + A.w, y: A.y + A.h / 2 }, p1 = { x: B.x + B.w, y: B.y + B.h / 2 };
    return { p0, p1, ctrl: { x: A.x + A.w + 40 + Math.abs(p1.y - p0.y) * 0.25, y: (p0.y + p1.y) / 2 } };
  }
  const p0 = edgePoint(A, center(B)), p1 = edgePoint(B, center(A));
  const mx = (p0.x + p1.x) / 2, my = (p0.y + p1.y) / 2;
  const dx = p1.x - p0.x, dy = p1.y - p0.y, len = Math.hypot(dx, dy) || 1;
  return { p0, p1, ctrl: { x: mx - (dy / len) * 30, y: my + (dx / len) * 30 } };
}
const bez = (t, a, c, b) => (1 - t) * (1 - t) * a + 2 * (1 - t) * t * c + t * t * b;

// Animates packets; returns a promise that resolves when all have arrived. cancel() stops it early.
export function animatePackets(svg, layout, packets, speed, token) {
  const layer = el('g', { class: 'packets' }, svg);
  const dur = 1300 / speed;
  const items = packets.map((p) => {
    const path = packetPath(layout, p.from, p.to);
    const trail = el('path', { d: `M${path.p0.x},${path.p0.y} Q${path.ctrl.x},${path.ctrl.y} ${path.p1.x},${path.p1.y}`, class: 'trail', stroke: p.color }, layer);
    const g = el('g', { class: 'packet', opacity: 0 }, layer);
    if (p.dot || !p.label) {
      el('circle', { r: 6, fill: p.color, stroke: 'white', 'stroke-width': 1.5 }, g);
    } else {
      const w = p.label.length * 6.4 + 14;
      el('rect', { x: -w / 2, y: -10, width: w, height: 20, rx: 10, fill: p.color, stroke: 'white', 'stroke-width': 1.5 }, g);
      text(g, 0, 4, p.label, '', { 'text-anchor': 'middle' });
    }
    return { p, path, g, trail, delay: (p.delay ?? 0) * 1000 / speed };
  });
  const total = Math.max(0, ...items.map((i) => i.delay)) + dur;
  return new Promise((resolve) => {
    const start = performance.now();
    const frame = (now) => {
      if (token.cancelled) { layer.remove(); resolve(false); return; }
      const t0 = now - start;
      for (const it of items) {
        const t = Math.min(1, Math.max(0, (t0 - it.delay) / dur));
        const e = t < 0.5 ? 2 * t * t : 1 - Math.pow(-2 * t + 2, 2) / 2;
        const { p0, ctrl, p1 } = it.path;
        it.g.setAttribute('transform', `translate(${bez(e, p0.x, ctrl.x, p1.x)},${bez(e, p0.y, ctrl.y, p1.y)})`);
        it.g.setAttribute('opacity', t <= 0 ? 0 : t >= 1 ? 0 : 1);
        it.trail.setAttribute('opacity', t <= 0 ? 0 : t >= 1 ? 0.15 : 0.5);
      }
      if (t0 < total) requestAnimationFrame(frame);
      else { setTimeout(() => layer.remove(), 400); resolve(true); }
    };
    requestAnimationFrame(frame);
  });
}

// ---------- DAG ----------

export function dagLayout(nodes) {
  const col = [];
  nodes.forEach((n) => { col[n.id] = n.parents.length ? Math.max(...n.parents.map((p) => col[p] + (n.kind === 'wide' ? 1 : 0))) : 0; });
  // Group each node with the narrow chain it belongs to so stage boxes stay contiguous.
  const root = [];
  nodes.forEach((n) => { const narrowParents = n.kind === 'wide' ? [] : n.parents.filter((p) => col[p] === col[n.id]); root[n.id] = narrowParents.length ? Math.min(...narrowParents.map((p) => root[p])) : n.id; });
  const cols = [];
  nodes.forEach((n) => (cols[col[n.id]] ??= []).push(n.id));
  const pos = {};
  const NW = 210, NH = 34, GAP = 12, CW = 300, TOP = 44, CHAIN_GAP = 64;
  let maxY = 0;
  cols.forEach((ids, c) => {
    ids.sort((a, b) => root[a] - root[b] || a - b);
    let y = TOP, prevRoot = null;
    ids.forEach((id) => {
      if (prevRoot !== null && root[id] !== prevRoot) y += CHAIN_GAP;
      pos[id] = { x: 30 + c * CW, y, w: NW, h: NH };
      y += NH + GAP;
      prevRoot = root[id];
    });
    maxY = Math.max(maxY, y);
  });
  return { pos, width: Math.max(520, 30 + cols.length * CW), height: maxY + 40, NW, NH };
}

export function renderDag(svg, nodes, layout, stages, state, newIds) {
  svg.replaceChildren();
  const { pos } = layout;
  svg.setAttribute('viewBox', `0 0 ${layout.width} ${layout.height}`);
  // Fit the panel, but never draw larger than natural size.
  svg.setAttribute('preserveAspectRatio', 'xMinYMin meet');
  svg.style.maxWidth = `${layout.width}px`;
  svg.style.maxHeight = `${layout.height}px`;
  const defs = el('defs', {}, svg);
  for (const [id, color] of [['arr', '#64748b'], ['arrw', '#ea580c']]) {
    const m = el('marker', { id, viewBox: '0 0 10 10', refX: 9, refY: 5, markerWidth: 7, markerHeight: 7, orient: 'auto-start-reverse' }, defs);
    el('path', { d: 'M0,0 L10,5 L0,10 z', fill: color }, m);
  }
  const shown = new Set(state.lineage);
  if (!shown.size) {
    svg.setAttribute('viewBox', '0 0 520 60');
    svg.style.maxWidth = svg.style.maxHeight = 'none';
    text(svg, 10, 30, 'Transformations appear here as the driver records them.', 'empty-note');
    return;
  }

  // Stage boxes for the current job.
  if (state.dag) {
    for (const sid of state.dag.stages) {
      const s = stages[sid];
      const ps = s.nodes.map((id) => pos[id]);
      const x0 = Math.min(...ps.map((p) => p.x)) - 12, x1 = Math.max(...ps.map((p) => p.x + p.w)) + 12;
      const y0 = Math.min(...ps.map((p) => p.y)) - 30, y1 = Math.max(...ps.map((p) => p.y + p.h)) + 30;
      const status = state.stageStatus[sid] ?? 'waiting';
      el('rect', { x: x0, y: y0, width: x1 - x0, height: y1 - y0, rx: 10, class: `stage-box ${status}` }, svg);
      const tasks = state.taskStatus[sid] ?? [];
      const title = text(svg, x0 + 10, y0 + 18, `Stage ${sid}`, 'stage-title', { fill: stageColor(sid) });
      const info = el('tspan', { dx: 8, class: 'small', 'font-weight': 400 }, title);
      info.textContent = status === 'skipped' ? 'skipped (reused)' : `${tasks.length} task${tasks.length > 1 ? 's' : ''} · ${status}`;
      const sq = Math.min(12, (x1 - x0 - 20) / Math.max(tasks.length, 1) - 3);
      tasks.forEach((t, i) => el('rect', { x: x0 + 10 + i * (sq + 3), y: y1 - 20, width: sq, height: sq, rx: 2, class: `task-sq ${status === 'skipped' ? 'pending' : t}` }, svg));
    }
  }

  // Edges.
  for (const n of nodes) {
    if (!shown.has(n.id)) continue;
    for (const p of n.parents) {
      const a = pos[p], b = pos[n.id];
      const wide = n.kind === 'wide';
      if (a.x === b.x) {
        const x = a.x + a.w / 2 + (b.y < a.y ? 0 : 0);
        el('path', { d: `M${x},${a.y + a.h} L${x},${b.y}`, class: 'edge', 'marker-end': 'url(#arr)' }, svg);
      } else {
        const x0 = a.x + a.w, y0 = a.y + a.h / 2, x1 = b.x, y1 = b.y + b.h / 2;
        el('path', { d: `M${x0},${y0} C${x0 + 40},${y0} ${x1 - 40},${y1} ${x1},${y1}`, class: `edge ${wide ? 'wide' : ''}`, 'marker-end': `url(#${wide ? 'arrw' : 'arr'})` }, svg);
        if (wide) text(svg, (x0 + x1) / 2, (y0 + y1) / 2 - 7, 'shuffle', 'small', { 'text-anchor': 'middle', fill: 'var(--wide)', 'font-weight': 700 });
      }
    }
  }

  // Nodes.
  for (const n of nodes) {
    if (!shown.has(n.id)) continue;
    const p = pos[n.id];
    const g = el('g', { class: `dnode ${n.kind} ${newIds.includes(n.id) ? 'new' : ''}` }, svg);
    el('rect', { x: p.x, y: p.y, width: p.w, height: p.h, rx: 7 }, g);
    const t = text(g, p.x + 9, p.y + 15, clip(n.label, 27), '', { 'font-family': 'var(--mono)', 'font-size': 11.5 });
    el('title', {}, t).textContent = n.label;
    text(g, p.x + 9, p.y + 28, `${n.kind === 'source' ? 'source' : n.kind} · ${n.partitions} partition${n.partitions > 1 ? 's' : ''}`, 'small', { 'font-size': 10 });
    if (n.cached) {
      el('rect', { x: p.x + p.w - 50, y: p.y - 7, width: 44, height: 13, rx: 6.5, style: 'fill: var(--cache); stroke: none' }, g);
      text(g, p.x + p.w - 28, p.y + 3, 'cached', '', { 'text-anchor': 'middle', fill: 'white', 'font-size': 9, 'font-weight': 700 });
    }
  }
}
