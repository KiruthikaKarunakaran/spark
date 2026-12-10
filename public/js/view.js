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
  const H = Math.max(560, W * 150 + 40);
  const boxes = {};
  boxes.driver = { x: 16, y: 16, w: 300, h: H - 32 };
  const inner = ['code', 'sc', 'dag', 'ts', 'results'];
  const top = 66, gap = 12, ih = (H - 32 - (top - 16) - 16 - gap * (inner.length - 1)) / inner.length;
  inner.forEach((id, i) => { boxes[id] = { x: 32, y: top + i * (ih + gap), w: 268, h: ih }; });
  boxes.cm = { x: 380, y: 16, w: 240, h: 92 };
  boxes.storage = { x: 380, y: H - 128, w: 240, h: 112 };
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

export function renderCluster(svg, layout, state) {
  const { H, boxes, W, C } = layout;
  svg.setAttribute('viewBox', `0 0 1000 ${H}`);
  svg.replaceChildren();
  const active = new Set(state.active);
  const comp = (id, cls = '') => el('g', { class: `comp ${cls} ${active.has(id) ? 'active' : ''}`, 'data-id': id }, svg);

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
    if (id === 'results' && state.driverNote) text(g, b.x + 12, b.y + 54, `✓ ${state.driverNote}`, 'lbl', { fill: 'var(--cache)' });
    if (id === 'dag' && state.dag) text(g, b.x + 12, b.y + 54, `job ${state.dag.job}: ${state.dag.stages.length} stage${state.dag.stages.length > 1 ? 's' : ''}`, 'small', { fill: 'var(--ink)' });
    if (id === 'code' && state.lineage.length) text(g, b.x + 12, b.y + 54, `lineage: ${state.lineage.length} dataset${state.lineage.length > 1 ? 's' : ''}, ${state.jobsDone} job${state.jobsDone === 1 ? '' : 's'} done`, 'small', { fill: 'var(--ink)' });
  }

  // Cluster manager
  const c = boxes.cm;
  const gc = comp('cm');
  el('rect', { x: c.x, y: c.y, width: c.w, height: c.h, rx: 12, class: 'box', style: 'stroke: var(--cm)' }, gc);
  text(gc, c.x + 14, c.y + 26, 'Cluster manager', 'title', { fill: 'var(--cm)' });
  text(gc, c.x + 14, c.y + 46, 'YARN / Kubernetes / Standalone', 'sub');
  const ready = state.executors.filter((e) => e !== 'none').length;
  text(gc, c.x + 14, c.y + 70, ready ? `allocated: ${ready} executors × ${C} cores` : `free: ${W} workers × ${C} cores`, 'small', { fill: 'var(--ink)' });

  // Storage
  const s = boxes.storage;
  const gs = comp('storage');
  el('rect', { x: s.x, y: s.y, width: s.w, height: s.h, rx: 12, class: 'box', style: 'stroke: var(--storage)' }, gs);
  text(gs, s.x + 14, s.y + 24, 'Distributed storage', 'title', { fill: 'var(--storage)' });
  text(gs, s.x + 14, s.y + 42, 'HDFS / S3: input and output files', 'sub');
  for (let i = 0; i < 4; i++) el('rect', { x: s.x + 14 + i * 22, y: s.y + 54, width: 16, height: 20, rx: 2, fill: '#cbd5e1' }, gs);
  text(gs, s.x + 108, s.y + 69, 'input blocks', 'small');
  if (state.output.length) {
    state.output.slice(0, 6).forEach((_, i) => el('rect', { x: s.x + 14 + i * 22, y: s.y + 82, width: 16, height: 20, rx: 2, fill: 'var(--storage)' }, gs));
    text(gs, s.x + 14 + Math.min(state.output.length, 6) * 22 + 4, s.y + 97, `${state.output.length} output part${state.output.length > 1 ? 's' : ''}`, 'small', { fill: 'var(--ink)' });
  }

  // Workers and executors
  for (let w = 0; w < W; w++) {
    const b = boxes[`worker${w}`];
    const gw = comp(`worker${w}`);
    el('rect', { x: b.x, y: b.y, width: b.w, height: b.h, rx: 12, class: 'box region', style: 'stroke: #94a3b8' }, gw);
    text(gw, b.x + 14, b.y + 22, `Worker machine ${w + 1}`, 'lbl');
    const status = state.executors[w];
    text(gw, b.x + b.w - 14, b.y + 22, status === 'none' ? 'idle' : status === 'launching' ? 'starting executor…' : '', 'small', { 'text-anchor': 'end' });

    const e = boxes[`exec${w}`];
    const ge = comp(`exec${w}`, status === 'none' ? 'off' : '');
    el('rect', { x: e.x, y: e.y, width: e.w, height: e.h, rx: 9, class: 'box', style: `stroke: var(--exec); ${status === 'launching' ? 'stroke-dasharray: 5 4' : ''}` }, ge);
    text(ge, e.x + 10, e.y + 17, `Executor ${w + 1}`, 'lbl', { fill: 'var(--exec)' });
    text(ge, e.x + e.w - 10, e.y + 17, `JVM · ${C} core${C > 1 ? 's' : ''} = ${C} task slot${C > 1 ? 's' : ''}`, 'small', { 'text-anchor': 'end' });

    // Task slots
    const slotW = Math.min(60, (e.w - 20 - (C - 1) * 6) / C), slotH = Math.min(34, e.h - 68);
    for (let k = 0; k < C; k++) {
      const x = e.x + 10 + k * (slotW + 6), y = e.y + 25;
      const t = state.slots[w]?.[k];
      if (t) {
        el('rect', { x, y, width: slotW, height: slotH, rx: 5, class: `slot filled ${t.status}`, style: `fill: ${t.status === 'done' ? '#dcfce7' : stageColor(t.stage)}; stroke: ${t.status === 'done' ? 'var(--cache)' : stageColor(t.stage)}` }, ge);
        text(ge, x + slotW / 2, y + slotH / 2 + 4, t.status === 'done' ? `✓ ${t.stage}.${t.part}` : `task ${t.stage}.${t.part}`, 'small', { 'text-anchor': 'middle', fill: t.status === 'done' ? '#166534' : 'white', 'font-weight': 700, 'font-size': slotW < 50 ? 9 : 11 });
      } else {
        el('rect', { x, y, width: slotW, height: slotH, rx: 5, class: 'slot' }, ge);
        text(ge, x + slotW / 2, y + slotH / 2 + 4, 'free', 'small', { 'text-anchor': 'middle' });
      }
    }
    // Memory and disk rows
    const rowY = e.y + 25 + slotH + 8;
    const chips = (items, y, color, label) => {
      text(ge, e.x + 10, y + 9, label, 'small');
      const max = 8;
      items.slice(0, max).forEach((it, i) => {
        const r = el('rect', { x: e.x + 102 + i * 18, y, width: 14, height: 11, rx: 2, fill: color }, ge);
        el('title', {}, r).textContent = it;
      });
      if (items.length > max) text(ge, e.x + 102 + max * 18, y + 9, `+${items.length - max}`, 'small');
    };
    if (e.h - (rowY - e.y) >= 30) {
      chips(state.cache[w], rowY, 'var(--cache)', 'memory cache');
      chips(state.shuffle[w], rowY + 15, 'var(--shuffle)', 'local disk');
    }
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
  svg.style.width = `${layout.width}px`;
  const defs = el('defs', {}, svg);
  for (const [id, color] of [['arr', '#64748b'], ['arrw', '#ea580c']]) {
    const m = el('marker', { id, viewBox: '0 0 10 10', refX: 9, refY: 5, markerWidth: 7, markerHeight: 7, orient: 'auto-start-reverse' }, defs);
    el('path', { d: 'M0,0 L10,5 L0,10 z', fill: color }, m);
  }
  const shown = new Set(state.lineage);
  if (!shown.size) {
    svg.setAttribute('viewBox', '0 0 1000 70');
    svg.style.width = '100%';
    text(svg, 30, 40, 'Nothing yet. Transformations will appear here as the driver records them.', 'empty-note');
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
