// Parses a small PySpark-style program into a lineage graph (RDD/DataFrame nodes) and a list of actions.
// It does not execute any user code: it only reads the chain of method calls.

const SOURCES = {
  textFile: 'Read text file', parallelize: 'Parallelize a local collection', wholeTextFiles: 'Read text files',
  range: 'Generate a range of numbers', csv: 'Read CSV', json: 'Read JSON', parquet: 'Read Parquet',
  orc: 'Read ORC', text: 'Read text', load: 'Load data', table: 'Read table', createDataFrame: 'Create DataFrame',
};

const NARROW = new Set([
  'map', 'flatMap', 'filter', 'mapValues', 'flatMapValues', 'mapPartitions', 'mapPartitionsWithIndex',
  'keys', 'values', 'sample', 'zipWithIndex', 'glom', 'keyBy', 'union', 'coalesce',
  'select', 'selectExpr', 'withColumn', 'withColumnRenamed', 'where', 'drop', 'limit', 'alias', 'unionByName', 'explode',
]);

const WIDE = new Set([
  'reduceByKey', 'groupByKey', 'aggregateByKey', 'combineByKey', 'foldByKey', 'sortByKey', 'sortBy', 'distinct',
  'join', 'leftOuterJoin', 'rightOuterJoin', 'fullOuterJoin', 'cogroup', 'repartition', 'partitionBy',
  'intersection', 'subtract', 'subtractByKey', 'orderBy', 'sort', 'dropDuplicates', 'groupBy',
]);

const GROUPED_AGGS = new Set(['agg', 'count', 'sum', 'avg', 'mean', 'max', 'min', 'pivot']);

const ACTIONS = {
  collect: 'Bring every result row back to the driver', count: 'Count the rows in every partition, then add up the counts on the driver',
  take: 'Fetch the first few rows', first: 'Fetch the first row', reduce: 'Combine all values into one, partly on executors and finally on the driver',
  saveAsTextFile: 'Write each partition to storage', foreach: 'Run a function on every row on the executors',
  show: 'Print the first rows on the driver', countByKey: 'Count rows per key and return a map to the driver',
  countByValue: 'Count each distinct value and return a map to the driver', top: 'Return the largest values', takeOrdered: 'Return the smallest values',
  foreachPartition: 'Run a function on every partition on the executors', toPandas: 'Bring every row back to the driver as pandas',
  save: 'Write the data to storage', saveAsTable: 'Write the data as a table', insertInto: 'Insert the data into a table',
  max: 'Find the maximum value', min: 'Find the minimum value', sum: 'Add up all values', mean: 'Average all values',
};
const WRITE_ACTIONS = new Set(['save', 'saveAsTable', 'insertInto', 'csv', 'json', 'parquet', 'orc', 'text']);
const IGNORED = new Set(['option', 'options', 'format', 'mode', 'schema', 'partitionBy', 'bucketBy', 'header']);

const LIMITED_ACTIONS = new Set(['take', 'first', 'show']);

export class ParseError extends Error {
  constructor(message, line) { super(line ? `Line ${line}: ${message}` : message); this.line = line; }
}

// Joins continuation lines and strips comments, keeping the starting line number of each statement.
function statements(code) {
  const out = [];
  let buf = '', start = 0, depth = 0, quote = null;
  const lines = code.replace(/\r/g, '').split('\n');
  lines.forEach((raw, idx) => {
    let line = '';
    for (let i = 0; i < raw.length; i++) {
      const ch = raw[i];
      if (quote) { line += ch; if (ch === '\\') { line += raw[++i] ?? ''; } else if (ch === quote) quote = null; continue; }
      if (ch === '#') break;
      if (ch === '"' || ch === "'") quote = ch;
      if ('([{'.includes(ch)) depth++;
      if (')]}'.includes(ch)) depth--;
      line += ch;
    }
    quote = null;
    let continued = false;
    if (line.trimEnd().endsWith('\\')) { line = line.trimEnd().slice(0, -1); continued = true; }
    if (!buf.trim()) start = idx + 1;
    buf += ' ' + line;
    if (depth <= 0 && !continued && !/^\s*\./.test(lines[idx + 1] ?? '')) {
      if (buf.trim()) out.push({ text: buf.trim(), line: start });
      buf = ''; depth = 0;
    }
  });
  if (buf.trim()) out.push({ text: buf.trim(), line: start });
  return out;
}

// Splits "a.b(x).c(y, z)" into base "a" and calls [{name:'b', args:'x'}, ...].
function chain(text, line) {
  let i = 0;
  const ws = () => { while (/\s/.test(text[i] ?? '')) i++; };
  const ident = () => { ws(); const m = /^[A-Za-z_][A-Za-z0-9_]*/.exec(text.slice(i)); if (!m) return null; i += m[0].length; return m[0]; };
  const base = ident();
  if (!base) throw new ParseError(`expected a variable name, sc or spark, found "${text.slice(i, i + 20)}"`, line);
  const calls = [];
  for (;;) {
    ws();
    if (i >= text.length) break;
    if (text[i] === '(' && calls.length === 0 && base) throw new ParseError(`"${base}(...)" is not a Spark method call`, line);
    if (text[i] !== '.') throw new ParseError(`unexpected "${text.slice(i, i + 20)}"`, line);
    i++;
    const name = ident();
    if (!name) throw new ParseError('expected a method name after "."', line);
    ws();
    let args = null;
    if (text[i] === '(') {
      let depth = 0, quote = null, s = i;
      for (; i < text.length; i++) {
        const ch = text[i];
        if (quote) { if (ch === '\\') i++; else if (ch === quote) quote = null; continue; }
        if (ch === '"' || ch === "'") quote = ch;
        else if ('([{'.includes(ch)) depth++;
        else if (')]}'.includes(ch) && --depth === 0) break;
      }
      if (depth !== 0) throw new ParseError(`unclosed "(" after ${name}`, line);
      args = text.slice(s + 1, i);
      i++;
    }
    calls.push({ name, args });
  }
  return { base, calls };
}

// Splits top-level comma-separated arguments.
function splitArgs(args) {
  const out = [];
  let depth = 0, quote = null, cur = '';
  for (let i = 0; i < (args ?? '').length; i++) {
    const ch = args[i];
    if (quote) { cur += ch; if (ch === '\\') cur += args[++i] ?? ''; else if (ch === quote) quote = null; continue; }
    if (ch === '"' || ch === "'") quote = ch;
    if ('([{'.includes(ch)) depth++;
    if (')]}'.includes(ch)) depth--;
    if (ch === ',' && depth === 0) { out.push(cur.trim()); cur = ''; } else cur += ch;
  }
  if (cur.trim()) out.push(cur.trim());
  return out;
}

const intArg = (arg) => (arg && /^\d+$/.test(arg) ? parseInt(arg, 10) : null);
const kwInt = (args, key) => { const a = args.find((x) => x.startsWith(key + '=')); return a ? intArg(a.split('=')[1].trim()) : null; };
const lastInt = (args) => { for (let k = args.length - 1; k >= 0; k--) { const n = intArg(args[k]) ?? (args[k].includes('=') ? intArg(args[k].split('=')[1].trim()) : null); if (n) return n; } return null; };
const shortArgs = (args) => { const s = (args ?? '').replace(/\s+/g, ' ').trim(); return s.length > 28 ? s.slice(0, 26) + '…' : s; };

// settings: { defaultParallelism, shufflePartitions }
export function parseProgram(code, settings) {
  const nodes = [];
  const actions = [];
  const vars = new Map();
  const add = (node) => { node.id = nodes.length; nodes.push(node); return node.id; };

  for (const { text, line } of statements(code)) {
    let target = null, expr = text;
    const assign = /^([A-Za-z_][A-Za-z0-9_]*)\s*=(?!=)\s*(.*)$/.exec(text);
    if (assign) { target = assign[1]; expr = assign[2]; }
    if (/^(import|from)\s/.test(text)) continue;
    const { base, calls } = chain(expr, line);

    // value: {kind:'node', id} | {kind:'session'} | {kind:'reader'} | {kind:'writer', id} | {kind:'grouped', id, keys} | {kind:'result'}
    let value;
    if (base === 'sc' || base === 'spark' || base === 'sparkContext') value = { kind: 'session', df: base === 'spark' };
    else if (vars.has(base)) value = vars.get(base);
    else throw new ParseError(`unknown variable "${base}". Define it earlier, or start from sc or spark.`, line);

    for (const { name, args: rawArgs } of calls) {
      const args = splitArgs(rawArgs);
      const label = `${name}(${shortArgs(rawArgs)})`;
      if (value.kind === 'session') {
        if (name === 'sparkContext') { value = { kind: 'session', df: false }; continue; }
        if (name === 'read') { value = { kind: 'reader' }; continue; }
        if (SOURCES[name]) {
          const df = value.df && name !== 'textFile' && name !== 'parallelize';
          const parts = intArg(args[1]) ?? kwInt(args, 'numSlices') ?? kwInt(args, 'minPartitions') ?? (name === 'range' ? intArg(args[3]) : null) ?? settings.defaultParallelism;
          value = { kind: 'node', id: add({ op: name, label, kind: 'source', df, partitions: parts, parents: [], line, desc: SOURCES[name] }) };
          continue;
        }
        throw new ParseError(`"${base}.${name}" is not supported. Start with sc.textFile, sc.parallelize, spark.range or spark.read.csv.`, line);
      }
      if (value.kind === 'reader') {
        if (IGNORED.has(name)) continue;
        if (SOURCES[name]) {
          value = { kind: 'node', id: add({ op: name, label: `read.${label}`, kind: 'source', df: true, partitions: settings.defaultParallelism, parents: [], line, desc: SOURCES[name] }) };
          continue;
        }
        throw new ParseError(`"read.${name}" is not supported. Use read.csv, read.json, read.parquet or read.load.`, line);
      }
      if (value.kind === 'writer') {
        if (IGNORED.has(name)) continue;
        if (WRITE_ACTIONS.has(name)) {
          actions.push({ op: `write.${name}`, label: `write.${label}`, target: value.id, line, desc: 'Write each partition to storage', kind: 'write' });
          value = { kind: 'result' };
          continue;
        }
        throw new ParseError(`"write.${name}" is not supported. Use write.parquet, write.csv or write.save.`, line);
      }
      if (value.kind === 'grouped') {
        if (!GROUPED_AGGS.has(name)) throw new ParseError(`after groupBy, call an aggregation such as agg, count or sum, not "${name}"`, line);
        value = { kind: 'node', id: add({ op: 'groupBy', label: `groupBy(${value.keys}).${label}`, kind: 'wide', df: true, partitions: settings.shufflePartitions, parents: [value.id], line }) };
        continue;
      }
      if (value.kind === 'result') throw new ParseError(`"${name}" is called on the result of an action, which is ordinary data on the driver, not a distributed dataset`, line);

      const node = nodes[value.id];
      if (name === 'cache' || name === 'persist') { node.cached = true; continue; }
      if (name === 'unpersist') { node.cached = false; continue; }
      if (name === 'rdd' || name === 'toDF') { continue; }
      if (name === 'write') { value = { kind: 'writer', id: value.id }; continue; }
      if (node.df && name === 'groupBy') { value = { kind: 'grouped', id: value.id, keys: shortArgs(rawArgs) }; continue; }

      const otherParents = [];
      if (['join', 'leftOuterJoin', 'rightOuterJoin', 'fullOuterJoin', 'cogroup', 'union', 'unionByName', 'intersection', 'subtract', 'subtractByKey'].includes(name)) {
        const other = args[0] && /^[A-Za-z_][A-Za-z0-9_]*$/.test(args[0]) ? vars.get(args[0]) : null;
        if (!other || other.kind !== 'node') throw new ParseError(`${name} needs another dataset variable as its first argument, such as ${name}(other)`, line);
        otherParents.push(other.id);
      }
      const parents = [value.id, ...otherParents];
      const parentParts = parents.map((p) => nodes[p].partitions);

      if (NARROW.has(name)) {
        let partitions = parentParts[0];
        if (name === 'union' || name === 'unionByName') partitions = parentParts.reduce((a, b) => a + b, 0);
        if (name === 'coalesce') partitions = Math.min(intArg(args[0]) ?? partitions, partitions);
        if (name === 'limit') partitions = 1;
        value = { kind: 'node', id: add({ op: name, label, kind: 'narrow', df: node.df, partitions, parents, line }) };
        continue;
      }
      if (WIDE.has(name)) {
        const explicit = lastInt(args);
        const partitions = explicit ?? (node.df ? settings.shufflePartitions : Math.max(...parentParts));
        value = { kind: 'node', id: add({ op: name, label, kind: 'wide', df: node.df, partitions, parents, line }) };
        continue;
      }
      if (ACTIONS[name]) {
        actions.push({ op: name, label, target: value.id, line, desc: ACTIONS[name], kind: LIMITED_ACTIONS.has(name) ? 'limited' : name === 'saveAsTextFile' ? 'write' : 'collect' });
        value = { kind: 'result' };
        continue;
      }
      throw new ParseError(`"${name}" is not a supported transformation or action yet`, line);
    }
    if (target) vars.set(target, value);
  }

  if (!nodes.length) throw new ParseError('the program creates no dataset. Start with sc.textFile(...), sc.parallelize(...) or spark.read.csv(...).');
  if (!actions.length) throw new ParseError('the program has no action, so Spark would do nothing. Transformations are lazy: add an action such as .collect() or .count().');
  return { nodes, actions };
}
