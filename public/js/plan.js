// Turns a parsed program into stages (like Spark's DAGScheduler) and a list of explained, animated steps.

const esc = (s) => String(s).replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' })[c]);
const code = (s) => `<code>${esc(s)}</code>`;
const plural = (n, word) => `${n} ${word}${n === 1 ? '' : 's'}`;
const clone = (x) => structuredClone(x);

const NARROW_WHY = {
  map: 'each input row becomes exactly one output row',
  flatMap: 'each input row becomes zero or more output rows',
  filter: 'rows are kept or dropped one at a time',
  coalesce: 'it merges neighbouring partitions without moving data across the network',
  union: 'it simply puts the partitions of both inputs side by side',
};

// Builds stages for every job. Shuffle map stages are shared across jobs, as in Spark.
export function buildJobs(program) {
  const { nodes, actions } = program;
  const stages = [];
  const shuffleStageFor = new Map(); // "wideId:parentId" -> stage

  const newStage = (rdd, type) => {
    const stageNodes = [];
    const parentStages = [];
    const seen = new Set();
    const visit = (id) => {
      if (seen.has(id)) return;
      seen.add(id);
      stageNodes.push(id);
      const n = nodes[id];
      for (const p of n.parents) {
        if (n.kind === 'wide') parentStages.push(shuffleStage(id, p));
        else visit(p);
      }
    };
    visit(rdd);
    const uniqueParents = [...new Set(parentStages)];
    const stage = { id: stages.length, rdd, type, nodes: stageNodes.sort((a, b) => a - b), parents: uniqueParents.map((s) => s.id), partitions: nodes[rdd].partitions };
    stages.push(stage);
    return stage;
  };
  const shuffleStage = (wideId, parentId) => {
    const key = `${wideId}:${parentId}`;
    if (!shuffleStageFor.has(key)) {
      // Spark creates parent stages before children, so parents get lower ids.
      shuffleStageFor.set(key, null);
      const s = newStage(parentId, 'shuffle');
      s.shuffleTo = wideId;
      shuffleStageFor.set(key, s);
    }
    return shuffleStageFor.get(key);
  };

  const jobs = actions.map((action, j) => {
    const result = newStage(action.target, 'result');
    result.action = action;
    const all = [];
    const collect = (s) => { if (all.includes(s.id)) return; s.parents.forEach((p) => collect(stages[p])); all.push(s.id); };
    collect(result);
    return { id: j, action, resultStage: result.id, stageIds: all };
  });
  return { stages, jobs };
}

export function buildSteps(program, cluster) {
  const { nodes, actions } = program;
  const { stages, jobs } = buildJobs(program);
  const W = cluster.workers, C = cluster.cores, slotsTotal = W * C;
  const steps = [];

  const state = {
    active: [],
    executors: Array(W).fill('none'),
    slots: Array.from({ length: W }, () => Array(C).fill(null)),
    shuffle: Array.from({ length: W }, () => []),
    cache: Array.from({ length: W }, () => []),
    output: [],
    lineage: [],
    dag: null, // { job, stages: [ids], skipped: [ids] }
    stageStatus: {},
    taskStatus: {},
    driverNote: '',
    doing: {}, // component id -> what it is doing in this step
    busy: false, // true while the program waits for a job
    resultsIn: 0, // partition results the driver received for the current job
    jobsDone: 0,
  };
  const computedShuffle = new Set();
  const materialized = new Set(); // cached node ids already stored on executors

  const push = (title, text, opts = {}) => {
    steps.push({ title, text, state: clone(state), packets: opts.packets ?? [], line: opts.line ?? null, phase: opts.phase ?? '' });
    state.active = [];
    state.doing = {};
  };
  const stageChain = (s) => s.nodes.map((id) => nodes[id].op).join(' → ');
  const allExec = (txt) => Object.fromEntries(Array.from({ length: W }, (_, w) => [`exec${w}`, txt]));
  const allWorkers = (txt) => Object.fromEntries(Array.from({ length: W }, (_, w) => [`worker${w}`, txt]));

  // 1. Application start and executor allocation.
  state.active = ['driver', 'sc'];
  state.doing = { code: 'starting your main() program', sc: 'creating the SparkContext', cm: 'waiting for an application', ...allWorkers('idle machine, nothing running') };
  push('Your application starts on the driver',
    `The <b>driver</b> is the process that runs your program. Its first job is to create the <b>SparkSession / SparkContext</b>, the entry point to the cluster. The <b>cluster manager</b> (YARN, Kubernetes or Spark Standalone) and the <b>${plural(W, 'worker')}</b> are waiting. No data has been touched yet.`,
    { phase: 'Setup' });

  state.active = ['sc', 'cm'];
  state.doing = { sc: `asking for ${W} executors × ${C} cores`, cm: 'finding machines with free cores' };
  push('The driver asks the cluster manager for executors',
    `The SparkContext registers the application with the cluster manager and asks for <b>${plural(W, 'executor')}</b> with <b>${plural(C, 'core')}</b> each. The cluster manager only hands out resources; it never runs your code or sees your data.`,
    { phase: 'Setup', packets: [{ from: 'sc', to: 'cm', label: `need ${W}×${C} cores`, color: 'var(--driver)' }] });

  state.active = ['cm', ...Array.from({ length: W }, (_, w) => `worker${w}`)];
  state.executors = Array(W).fill('launching');
  state.doing = { cm: `starting ${W} executors on ${W} workers`, sc: 'waiting for executors', ...allWorkers('launching an executor JVM') };
  push('Workers launch executor processes',
    `The cluster manager tells each worker machine to start an <b>executor</b>: a separate JVM process that will run tasks and keep data in memory. Each core is a <b>task slot</b>, so this cluster can run <b>${slotsTotal} tasks at the same time</b>.`,
    { phase: 'Setup', packets: Array.from({ length: W }, (_, w) => ({ from: 'cm', to: `worker${w}`, label: 'launch executor', color: 'var(--cm)', delay: w * 0.12 })) });

  state.active = ['sc', ...Array.from({ length: W }, (_, w) => `exec${w}`)];
  state.executors = Array(W).fill('ready');
  state.doing = { sc: `${W} executors connected`, cm: `allocated ${W * C} cores to this app`, ...allExec('registering with the driver') };
  push('Executors register with the driver',
    `Every executor connects back to the driver directly. From now on the driver talks to executors itself, without the cluster manager in between. (With dynamic allocation, Spark would request executors later, when tasks are waiting.)`,
    { phase: 'Setup', packets: Array.from({ length: W }, (_, w) => ({ from: `exec${w}`, to: 'sc', label: 'registered', color: 'var(--exec)', delay: w * 0.12 })) });

  // 2. Walk the program in order: transformations are lazy, actions run jobs.
  const events = [];
  const byLine = new Map();
  nodes.forEach((n) => { if (!byLine.has(n.line)) byLine.set(n.line, []); byLine.get(n.line).push(n.id); });
  [...byLine.entries()].forEach(([line, ids]) => events.push({ type: 'lazy', line, ids }));
  jobs.forEach((job) => events.push({ type: 'job', line: job.action.line + 0.5, job }));
  events.sort((a, b) => a.line - b.line);

  for (const ev of events) {
    if (ev.type === 'lazy') {
      state.lineage.push(...ev.ids);
      state.active = ['code'];
      state.doing = { code: `recording ${ev.ids.map((id) => nodes[id].op).join(', ')} (no work yet)`, sc: `lineage now has ${state.lineage.length} dataset${state.lineage.length > 1 ? 's' : ''}`, ...allExec('idle: transformations are lazy') };
      const parts = ev.ids.map((id) => {
        const n = nodes[id];
        if (n.kind === 'source') return `${code(n.label)} defines where data comes from, split into <b>${plural(n.partitions, 'partition')}</b>. Spark does not read anything yet.`;
        if (n.kind === 'narrow') return `${code(n.label)} is a <span class="tag narrow">narrow</span> transformation: each output partition needs only one input partition${NARROW_WHY[n.op] ? ` (${NARROW_WHY[n.op]})` : ''}. It can run in the same task as the step before it.`;
        return `${code(n.label)} is a <span class="tag wide">wide</span> transformation: rows with the same key may sit in any input partition, so data must be <b>shuffled</b> across the network into <b>${plural(n.partitions, 'partition')}</b>. Spark will start a new stage here.`;
      });
      const cached = ev.ids.filter((id) => nodes[id].cached);
      if (cached.length) parts.push(`${code('cache()')} only marks the dataset: executors will keep its partitions in memory the first time an action computes it.`);
      push(`Line ${ev.line}: a lazy transformation`, `${parts.join('<br><br>')}<br><br><b>Nothing runs on the cluster.</b> The driver only adds a node to the <b>lineage</b> graph shown below.`, { line: ev.line, phase: 'Lazy' });
      continue;
    }

    const { job } = ev;
    const action = job.action;
    const resultStage = stages[job.resultStage];

    // Which stages really run? Skip shuffle stages whose output exists and lineage behind materialized caches.
    const toRun = [];
    const cacheReads = {};
    const need = (s) => {
      if (toRun.includes(s.id)) return;
      const visit = (id, seen = new Set()) => {
        if (seen.has(id)) return; seen.add(id);
        const n = nodes[id];
        if (materialized.has(id)) { (cacheReads[s.id] ??= []).push(id); return; }
        for (const p of n.parents) {
          if (n.kind === 'wide') {
            const ps = stages.find((x) => x.type === 'shuffle' && x.rdd === p && x.shuffleTo === id);
            if (!computedShuffle.has(ps.id)) need(ps);
          } else visit(p, seen);
        }
      };
      visit(s.rdd);
      toRun.push(s.id);
    };
    need(resultStage);
    const skipped = job.stageIds.filter((id) => !toRun.includes(id));

    state.active = ['code', 'sc'];
    state.dag = null;
    state.busy = true;
    state.resultsIn = 0;
    state.driverNote = '';
    state.doing = { code: `called ${action.op}(), waiting for the result`, sc: `submitting job ${job.id}` };
    push(`Line ${action.line}: action ${action.op}() fires job ${job.id}`,
      `${code(action.label)} is an <b>action</b>: ${esc(action.desc.charAt(0).toLowerCase() + action.desc.slice(1))}. Actions need a real answer, so the SparkContext now submits <b>job ${job.id}</b> to the DAG scheduler.`,
      { line: action.line, phase: `Job ${job.id}`, packets: [{ from: 'code', to: 'sc', label: `runJob(${action.op})`, color: 'var(--driver)' }] });

    state.dag = { job: job.id, stages: job.stageIds, skipped };
    job.stageIds.forEach((id) => { state.stageStatus[id] = skipped.includes(id) ? 'skipped' : 'waiting'; state.taskStatus[id] = Array(taskCount(stages[id])).fill('pending'); });
    state.active = ['dag'];
    state.doing = { dag: `cut job ${job.id} into ${job.stageIds.length} stage${job.stageIds.length > 1 ? 's' : ''}${skipped.length ? `, ${skipped.length} skipped` : ''}` };
    const stageList = job.stageIds.map((id) => {
      const s = stages[id];
      return `<li><b>Stage ${id}</b>${skipped.includes(id) ? ' <span class="tag skip">skipped</span>' : ''}: ${code(stageChain(s))} → ${plural(taskCount(s), 'task')}</li>`;
    }).join('');
    let dagText = `The <b>DAG scheduler</b> walks the lineage backwards from ${code(nodes[action.target].label)} and cuts it into <b>stages</b> at every shuffle. Consecutive narrow steps are <b>pipelined</b> into one stage, so a task runs them back to back in memory.<ul>${stageList}</ul>`;
    if (skipped.length) dagText += `Skipped stages already ran in an earlier job: their shuffle files are still on the executors${Object.keys(cacheReads).length ? ', or the data they produce is cached' : ''}, so Spark reuses them.`;
    else if (job.stageIds.length > 1) dagText += `A stage can start only after the stages it depends on have finished writing their shuffle output.`;
    else dagText += `There is no shuffle, so the whole job is a single stage.`;
    push('The DAG scheduler splits the job into stages', dagText, { line: action.line, phase: `Job ${job.id}`, packets: [{ from: 'sc', to: 'dag', label: 'job DAG', color: 'var(--driver)' }] });

    for (const sid of toRun) {
      const s = stages[sid];
      const n = taskCount(s);
      const isSource = s.nodes.some((id) => nodes[id].kind === 'source');
      const readsShuffle = s.parents.length > 0 && s.nodes.some((id) => nodes[id].kind === 'wide');
      const fromCache = cacheReads[sid] ?? [];

      state.stageStatus[sid] = 'running';
      state.active = ['dag', 'ts'];
      state.doing = { dag: `submitting Stage ${sid}`, ts: `queued ${plural(n, 'task')} for Stage ${sid}` };
      push(`Stage ${sid} is submitted as ${plural(n, 'task')}`,
        `The DAG scheduler hands the <b>task scheduler</b> a <b>TaskSet</b>: one task per partition, ${plural(n, 'task')} in total. Every task runs the same code (${code(stageChain(s))}) on a different partition.${s.parents.length ? ` Its parent stage${s.parents.length > 1 ? 's' : ''} (${s.parents.map((p) => 'Stage ' + p).join(', ')}) ${s.parents.length > 1 ? 'have' : 'has'} finished, so the shuffle data it needs is ready.` : ''}${action.kind === 'limited' && s.type === 'result' ? ` ${code(action.op + '()')} needs only a few rows, so Spark first scans just one partition and runs more only if it needs them.` : ''}`,
        { phase: `Job ${job.id}`, packets: [{ from: 'dag', to: 'ts', label: `TaskSet ${sid} (${n})`, color: 'var(--driver)' }] });

      const waves = Math.ceil(n / slotsTotal);
      for (let wv = 0; wv < waves; wv++) {
        const tasks = Array.from({ length: Math.min(slotsTotal, n - wv * slotsTotal) }, (_, k) => wv * slotsTotal + k);
        // Spread tasks round-robin over executors so each gets a fair share.
        const placement = tasks.map((p, k) => ({ p, w: k % W, c: Math.floor(k / W) }));
        state.slots = Array.from({ length: W }, () => Array(C).fill(null));
        const ops = s.nodes.map((id) => nodes[id].op);
        placement.forEach(({ p, w, c }) => { state.slots[w][c] = { stage: sid, part: p, status: 'running', ops }; state.taskStatus[sid][p] = 'running'; });
        state.active = ['ts', ...[...new Set(placement.map((x) => `exec${x.w}`))]];

        const waiting = n - (wv * slotsTotal + tasks.length);
        state.doing = { ts: `launched ${plural(tasks.length, 'task')}${waiting ? `, ${waiting} waiting` : ''}` };
        for (let w = 0; w < W; w++) {
          const mine = placement.filter((x) => x.w === w).map((x) => `${sid}.${x.p}`);
          if (mine.length) state.doing[`exec${w}`] = `${readsShuffle && !fromCache.length ? 'shuffle read, then ' : fromCache.length ? 'reading cache, then ' : ''}running ${mine.length > 1 ? 'tasks' : 'task'} ${mine.join(', ')}`;
        }
        const packets = placement.map(({ p, w }, k) => ({ from: 'ts', to: `exec${w}`, label: `task ${sid}.${p}`, color: 'var(--task)', delay: k * 0.08 }));
        let how = '';
        if (fromCache.length) {
          how = `Each task reads its partition of ${code(nodes[fromCache[0]].label)} straight from executor memory, because it was cached by an earlier job. Nothing before it is recomputed.`;
        } else if (isSource) {
          const src = s.nodes.map((id) => nodes[id]).find((x) => x.kind === 'source');
          if (src.op === 'parallelize' || src.op === 'createDataFrame') how = `Each task carries its slice of the local collection from the driver.`;
          else if (src.op === 'range') how = `Each task generates its own range of numbers.`;
          else { state.doing.storage = 'serving input blocks'; how = `Each task reads one block of input from storage. The scheduler prefers executors on the same machine as the data (<b>data locality</b>) to avoid network transfer.`; placement.forEach(({ w }, k) => packets.push({ from: 'storage', to: `exec${w}`, label: 'read block', color: 'var(--storage)', delay: 0.5 + k * 0.08 })); }
        } else if (readsShuffle) {
          how = `<b>Shuffle read:</b> each task first fetches its share of the data from the shuffle files on <i>every</i> executor, so rows with the same key end up in the same task. This network transfer is why shuffles are expensive.`;
          for (let a = 0; a < W; a++) for (let b = 0; b < W; b++) if (a !== b && state.executors[b] === 'ready' && placement.some((x) => x.w === b)) packets.push({ from: `exec${a}`, to: `exec${b}`, label: '', color: 'var(--shuffle)', delay: 0.6 + (a + b) * 0.05, dot: true });
        }
        const waveNote = waves > 1 ? ` This is wave ${wv + 1} of ${waves}: there are ${plural(n, 'task')} but only ${slotsTotal} slots (${W} executors × ${C} cores), so the rest wait in the queue.` : '';
        push(`Stage ${sid}: ${waves > 1 ? `wave ${wv + 1}, ` : ''}tasks run on the executors`,
          `The task scheduler sends ${plural(tasks.length, 'task')} to free cores on the executors.${waveNote} ${how} Then every task runs ${code(stageChain(s))} row by row, in memory.`,
          { phase: `Job ${job.id}`, packets });

        // Finish the wave.
        const finish = [];
        placement.forEach(({ p, w, c }) => { state.slots[w][c].status = 'done'; state.taskStatus[sid][p] = 'done'; });
        s.nodes.filter((id) => nodes[id].cached && !materialized.has(id) && !(cacheReads[sid] ?? []).includes(id)).forEach((id) => {
          placement.forEach(({ p, w }) => { state.cache[w].push(`${nodes[id].op} P${p}`); });
        });
        let text;
        const execDoing = (txt) => placement.forEach(({ w }) => { state.doing[`exec${w}`] = txt; });
        state.doing = { ts: `${state.taskStatus[sid].filter((t) => t === 'done').length} of ${n} tasks done` };
        if (s.type === 'shuffle') execDoing('writing shuffle files to local disk');
        else if (action.kind === 'write') { execDoing('writing output files'); state.doing.storage = 'receiving part files'; }
        else if (action.op.startsWith('foreach')) execDoing('ran your function on its rows');
        else { execDoing('sending results to the driver'); state.doing.results = 'receiving partition results'; state.resultsIn += placement.length; }
        if (s.type === 'shuffle') {
          placement.forEach(({ p, w }) => state.shuffle[w].push(`S${sid}.P${p}`));
          placement.forEach(({ w }, k) => finish.push({ from: `exec${w}`, to: 'ts', label: 'done', color: 'var(--exec)', delay: k * 0.06 }));
          text = `<b>Shuffle write:</b> each task sorts its output by the key's target partition and writes it to the executor's local disk as shuffle files (the purple blocks). It then reports to the task scheduler that it finished and where its files are.`;
        } else if (action.kind === 'write') {
          placement.forEach(({ w }, k) => finish.push({ from: `exec${w}`, to: 'storage', label: 'write part', color: 'var(--storage)', delay: k * 0.06 }));
          placement.forEach(({ p }) => state.output.push(`part-${String(p).padStart(5, '0')}`));
          text = `Each task writes its partition as a separate file (${code('part-0000N')}) directly to storage. Data never passes through the driver.`;
        } else if (action.op === 'foreach' || action.op === 'foreachPartition') {
          placement.forEach(({ w }, k) => finish.push({ from: `exec${w}`, to: 'ts', label: 'done', color: 'var(--exec)', delay: k * 0.06 }));
          text = `Each task ran your function on its rows inside the executor, so any ${code('print')} output lands in the executor logs, not on the driver.`;
        } else {
          const what = action.op === 'count' ? 'its row count' : ['collect', 'toPandas', 'take', 'first', 'show', 'top', 'takeOrdered'].includes(action.op) ? 'its rows' : 'its partial result';
          placement.forEach(({ p, w }, k) => finish.push({ from: `exec${w}`, to: 'results', label: `P${p} result`, color: 'var(--exec)', delay: k * 0.06 }));
          text = `Each task sends ${what} back to the driver.`;
        }
        const cachedNow = s.nodes.filter((id) => nodes[id].cached && !materialized.has(id) && !(cacheReads[sid] ?? []).includes(id));
        if (cachedNow.length) text += ` Because ${code(nodes[cachedNow[0]].label)} is marked with ${code('cache()')}, executors also keep its partitions in memory (the green blocks) for later jobs.`;
        const lastWave = wv === waves - 1;
        if (lastWave) {
          state.stageStatus[sid] = 'done';
          text += ` ${n === 1 ? 'The task' : `All ${n} tasks`} succeeded, so <b>Stage ${sid} is complete</b>.`;
          if (s.type === 'shuffle') text += ` The next stage can start.`;
        }
        state.active = [...[...new Set(placement.map((x) => `exec${x.w}`))], s.type === 'shuffle' ? 'ts' : action.kind === 'write' ? 'storage' : 'results'];
        push(`Stage ${sid}: ${waves > 1 ? `wave ${wv + 1} ` : 'tasks '}finish${lastWave ? 'ed' : ''}`, text, { phase: `Job ${job.id}`, packets: finish });
        state.slots = Array.from({ length: W }, () => Array(C).fill(null));
      }
      if (s.type === 'shuffle') computedShuffle.add(sid);
      if (taskCount(s) === s.partitions) s.nodes.filter((id) => nodes[id].cached).forEach((id) => materialized.add(id));
    }

    state.jobsDone++;
    state.busy = false;
    state.doing = { results: 'combined the partial results', code: `got the ${action.op}() result, continues`, dag: `job ${job.id} done` };
    state.active = ['results', 'code'];
    const resultText = {
      collect: `The driver now holds every row in its own memory. That is fine for small results, but ${code('collect()')} on a huge dataset can crash the driver.`,
      count: `The driver adds up the per-partition counts into one number.`,
      write: `The driver commits the job, so the output folder becomes visible with ${plural(state.output.length, 'part file')}.`,
      limited: `The driver prints or returns the few rows it asked for.`,
    };
    state.driverNote = action.kind === 'write' ? 'files written' : action.op === 'count' ? 'count returned' : action.op.startsWith('foreach') ? 'done' : 'result returned';
    push(`Job ${job.id} finished`,
      `${resultText[action.kind] ?? resultText[action.op] ?? 'The driver combines the partial results into the final answer and returns it to your program.'} Your program continues to the next line.<br><br>The executors stay alive, and their shuffle files${state.cache.some((c) => c.length) ? ' and cached partitions' : ''} remain, so later jobs can reuse them.`,
      { line: action.line, phase: `Job ${job.id}`, packets: [{ from: 'results', to: 'code', label: 'return', color: 'var(--driver)' }] });
  }

  state.active = ['sc', 'cm'];
  state.executors = Array(W).fill('none');
  state.slots = Array.from({ length: W }, () => Array(C).fill(null));
  state.shuffle = Array.from({ length: W }, () => []);
  state.cache = Array.from({ length: W }, () => []);
  state.doing = { sc: 'stopping, releasing executors', cm: 'reclaiming the cores', code: 'program finished', ...allWorkers('executor shut down, cores free') };
  push('spark.stop(): the application ends',
    `When the program calls ${code('spark.stop()')} (or exits), the driver shuts down its executors and tells the cluster manager to free the cores for other applications. Cached data and shuffle files disappear with the executors.`,
    { phase: 'End', packets: [{ from: 'sc', to: 'cm', label: 'release', color: 'var(--driver)' }] });

  return { steps, stages, jobs };

  function taskCount(s) {
    return s.type === 'result' && s.action?.kind === 'limited' ? 1 : s.partitions;
  }
}
