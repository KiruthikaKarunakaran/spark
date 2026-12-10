import { parseProgram, ParseError } from './parse.js';
import { buildSteps } from './plan.js';
import { clusterLayout, renderCluster, animatePackets, dagLayout, renderDag } from './view.js';

const PRESETS = [
  { name: 'Word count (2 stages, one shuffle)', code: `# Count how often each word appears
lines = sc.textFile("hdfs://logs/app.log", 4)
words = lines.flatMap(lambda line: line.split(" "))
pairs = words.map(lambda w: (w, 1))
counts = pairs.reduceByKey(lambda a, b: a + b)
counts.collect()` },
  { name: 'Filter and map (1 stage, no shuffle)', code: `# Only narrow transformations: one stage, no shuffle
logs = sc.textFile("s3://bucket/access.log")
errors = logs.filter(lambda l: "ERROR" in l)
codes = errors.map(lambda l: l.split(" ")[8])
codes.count()` },
  { name: 'More partitions than cores (waves)', code: `# 12 partitions but only 6 cores: tasks run in waves
nums = sc.parallelize(range(1000000), 12)
squares = nums.map(lambda x: x * x)
big = squares.filter(lambda x: x > 1000)
big.count()` },
  { name: 'Cache and reuse (3 jobs, skipped stages)', code: `# Each action is a separate job. Cache avoids recomputing.
sales = sc.textFile("hdfs://sales/2024.csv", 4)
rows = sales.map(lambda l: l.split(",")).cache()
rows.count()
byStore = rows.map(lambda r: (r[0], float(r[2]))).reduceByKey(lambda a, b: a + b)
byStore.collect()
byStore.sortBy(lambda kv: -kv[1]).take(5)` },
  { name: 'DataFrame join + groupBy (4 stages)', code: `# Two inputs are shuffled so matching user_ids meet
orders = spark.read.option("header", True).csv("s3://shop/orders.csv")
users = spark.read.parquet("s3://shop/users")
joined = orders.join(users, "user_id")
report = joined.groupBy("country").agg(F.sum("amount"))
report.write.mode("overwrite").parquet("s3://shop/report")` },
  { name: 'Distinct then sort (3 stages)', code: `# Two wide transformations in a row
words = sc.textFile("hdfs://books/*.txt", 4).flatMap(lambda l: l.split())
unique = words.distinct(6)
ordered = unique.sortBy(lambda w: w)
ordered.saveAsTextFile("hdfs://out/vocabulary")` },
];

const $ = (id) => document.getElementById(id);
const codeEl = $('code'), backdrop = $('backdrop'), errorEl = $('error');
const clusterSvg = $('cluster'), dagSvg = $('dag');
const sliders = ['workers', 'cores', 'parts', 'shuffle'];

let sim = null; // { steps, stages, program, layout, dag }
let idx = 0, playing = false, token = { cancelled: false }, timer = null, errorLine = null;

// ---------- Editor ----------
PRESETS.forEach((p, i) => $('preset').add(new Option(p.name, i)));
function paintBackdrop(highlight) {
  const lines = codeEl.value.split('\n');
  backdrop.replaceChildren(...lines.map((l, i) => {
    const d = document.createElement('div');
    d.dataset.n = i + 1;
    d.textContent = l || ' ';
    if (i + 1 === highlight) d.className = 'hl';
    if (i + 1 === errorLine) d.className = 'err';
    return d;
  }));
  backdrop.scrollTop = codeEl.scrollTop;
  backdrop.scrollLeft = codeEl.scrollLeft;
}
codeEl.addEventListener('input', () => { errorLine = null; errorEl.hidden = true; paintBackdrop(); });
codeEl.addEventListener('scroll', () => { backdrop.scrollTop = codeEl.scrollTop; backdrop.scrollLeft = codeEl.scrollLeft; });
codeEl.addEventListener('keydown', (e) => {
  if (e.key === 'Tab') { e.preventDefault(); document.execCommand('insertText', false, '    '); }
  if (e.key === 'Enter' && (e.metaKey || e.ctrlKey)) { e.preventDefault(); run(); }
});
$('preset').addEventListener('change', () => { codeEl.value = PRESETS[$('preset').value].code; errorLine = null; errorEl.hidden = true; paintBackdrop(); });

sliders.forEach((id) => $(id).addEventListener('input', () => { $(id + 'Out').textContent = $(id).value; }));
const settings = () => Object.fromEntries(sliders.map((id) => [id, +$(id).value]));

// ---------- Run ----------
function run() {
  const s = settings();
  errorLine = null;
  let program;
  try {
    program = parseProgram(codeEl.value, { defaultParallelism: s.parts, shufflePartitions: s.shuffle });
  } catch (e) {
    if (!(e instanceof ParseError)) throw e;
    errorEl.textContent = e.message;
    errorEl.hidden = false;
    errorLine = e.line ?? null;
    paintBackdrop();
    return;
  }
  errorEl.hidden = true;
  const { steps, stages } = buildSteps(program, { workers: s.workers, cores: s.cores });
  sim = { steps, stages, program, layout: clusterLayout(s.workers, s.cores), dag: dagLayout(program.nodes) };
  renderStepList();
  saveHash();
  if (matchMedia('(max-width: 900px)').matches) document.querySelector('.stage-card').scrollIntoView({ behavior: 'smooth' });
  playing = true;
  $('play').textContent = '⏸ Pause';
  $('live').classList.add('on');
  show(0, true);
}
$('run').addEventListener('click', run);

// ---------- Playback ----------
function renderStepList() {
  const ol = $('steps');
  let lastPhase = null;
  ol.replaceChildren(...sim.steps.map((st, i) => {
    const li = document.createElement('li');
    const ph = document.createElement('span');
    ph.className = 'ph';
    ph.textContent = st.phase !== lastPhase ? st.phase : '';
    if (st.phase !== lastPhase && i) li.classList.add('sep');
    lastPhase = st.phase;
    li.append(ph, document.createTextNode(st.title));
    li.addEventListener('click', () => { setPlaying(false); show(i, true); });
    return li;
  }));
}

async function show(i, animate) {
  token.cancelled = true;
  clearTimeout(timer);
  token = { cancelled: false };
  const my = token;
  idx = i;
  const step = sim.steps[i];
  $('phase').textContent = step.phase;
  $('counter').textContent = `${i + 1} / ${sim.steps.length}`;
  // Re-create the commentary nodes so their slide-in animation replays.
  const title = $('stepTitle'), body = $('stepText');
  const t2 = title.cloneNode(false), b2 = body.cloneNode(false);
  t2.textContent = step.title;
  b2.innerHTML = step.text;
  title.replaceWith(t2);
  body.replaceWith(b2);
  renderFeed(i);
  $('prev').disabled = i === 0;
  $('next').disabled = i === sim.steps.length - 1;
  [...$('steps').children].forEach((li, k) => { li.classList.toggle('current', k === i); li.classList.toggle('past', k < i); });
  const li = $('steps').children[i], ol = $('steps');
  if (li && (li.offsetTop < ol.scrollTop || li.offsetTop + li.offsetHeight > ol.scrollTop + ol.clientHeight)) ol.scrollTop = li.offsetTop - ol.clientHeight / 2;
  paintBackdrop(step.line);
  const prevLineage = i > 0 ? sim.steps[i - 1].state.lineage : [];
  const newIds = step.state.lineage.filter((id) => !prevLineage.includes(id));
  renderDag(dagSvg, sim.program.nodes, sim.dag, sim.stages, step.state, newIds);

  // Show the previous state while messages travel, then the new state.
  const speed = +$('speed').value;
  const dwell = Math.min(14000, 2200 + $('stepText').textContent.length * 28) / speed;
  const prevState = i > 0 ? sim.steps[i - 1].state : step.state;
  const bar = $('progress');
  bar.style.transition = 'none';
  bar.style.width = '0';
  if (animate && step.packets.length) {
    renderCluster(clusterSvg, sim.layout, { ...prevState, active: step.state.active, doing: step.state.doing }, { prev: prevState, speed, stages: sim.stages, nodes: sim.program.nodes });
    const done = await animatePackets(clusterSvg, sim.layout, step.packets, speed, my);
    if (!done || my.cancelled) return;
  }
  renderCluster(clusterSvg, sim.layout, step.state, { prev: animate ? prevState : step.state, taskMs: playing ? dwell : 2500 / speed, speed, stages: sim.stages, nodes: sim.program.nodes });
  if (playing && i < sim.steps.length - 1) {
    requestAnimationFrame(() => { bar.style.transition = `width ${dwell}ms linear`; bar.style.width = '100%'; });
    timer = setTimeout(() => { if (!my.cancelled) show(i + 1, true); }, dwell);
  } else if (playing) setPlaying(false);
}

function renderFeed(i) {
  const items = [];
  for (let k = i - 1; k >= Math.max(0, i - 6); k--) {
    const li = document.createElement('li');
    const t = document.createElement('span');
    t.className = 't';
    t.textContent = sim.steps[k].phase;
    li.append(t, document.createTextNode(sim.steps[k].title));
    items.push(li);
  }
  $('feed').replaceChildren(...items);
}

function setPlaying(p) {
  playing = p;
  $('live').classList.toggle('on', p);
  $('play').textContent = p ? '⏸ Pause' : '▶ Play';
  if (!sim) return;
  if (p) {
    if (idx >= sim.steps.length - 1) show(0, true);
    else show(idx, false);
  } else {
    clearTimeout(timer);
    const bar = $('progress');
    bar.style.transition = 'none';
    bar.style.width = '0';
  }
}
$('play').addEventListener('click', () => { if (!sim) return run(); setPlaying(!playing); });
$('next').addEventListener('click', () => { if (sim && idx < sim.steps.length - 1) { setPlaying(false); show(idx + 1, true); } });
$('prev').addEventListener('click', () => { if (sim && idx > 0) { setPlaying(false); show(idx - 1, false); } });
$('speed').addEventListener('change', () => { if (playing) show(idx, false); });
document.addEventListener('keydown', (e) => {
  if (e.target === codeEl || e.target.tagName === 'SELECT' || e.target.tagName === 'INPUT') return;
  if (e.key === 'ArrowRight') $('next').click();
  if (e.key === 'ArrowLeft') $('prev').click();
  if (e.key === ' ') { e.preventDefault(); $('play').click(); }
});

// ---------- Share via URL ----------
function saveHash() {
  const s = settings();
  const params = new URLSearchParams({ ...s, code: codeEl.value });
  history.replaceState(null, '', '#' + params.toString());
}
$('share').addEventListener('click', async () => {
  saveHash();
  try { await navigator.clipboard.writeText(location.href); $('share').textContent = 'Link copied ✓'; } catch { $('share').textContent = 'Copy the URL'; }
  setTimeout(() => { $('share').textContent = 'Share'; }, 2000);
});

// ---------- Start ----------
function init() {
  const params = new URLSearchParams(location.hash.slice(1));
  codeEl.value = params.get('code') ?? PRESETS[0].code;
  sliders.forEach((id) => { if (params.get(id)) { $(id).value = params.get(id); $(id + 'Out').textContent = $(id).value; } });
  paintBackdrop();
  const s = settings();
  // Draw the idle cluster so the page shows the picture before anything runs.
  renderCluster(clusterSvg, clusterLayout(s.workers, s.cores), { active: [], executors: Array(s.workers).fill('none'), slots: [], shuffle: Array(s.workers).fill([]), cache: Array(s.workers).fill([]), output: [], lineage: [], dag: null, driverNote: '', jobsDone: 0, doing: {}, busy: false, resultsIn: 0 });
  renderDag(dagSvg, [], { pos: {}, width: 520, height: 80 }, [], { lineage: [] }, []);
  sliders.forEach((id) => $(id).addEventListener('change', () => {
    if (sim) return;
    const t = settings();
    renderCluster(clusterSvg, clusterLayout(t.workers, t.cores), { active: [], executors: Array(t.workers).fill('none'), slots: [], shuffle: Array(t.workers).fill([]), cache: Array(t.workers).fill([]), output: [], lineage: [], dag: null, driverNote: '', jobsDone: 0, doing: {}, busy: false, resultsIn: 0 });
  }));
}
init();
