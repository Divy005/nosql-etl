import { PipelineScene, ENGINE_COLORS } from './scene.js';
import { Bars3D } from './bars3d.js';

// ---------------------------------------------------------------- helpers
const $ = (s, el = document) => el.querySelector(s);
const $$ = (s, el = document) => [...el.querySelectorAll(s)];
const ENGINES = ['mongodb', 'hive', 'pig', 'mapreduce'];
const NAMES = { mongodb: 'MongoDB', hive: 'Hive', pig: 'Pig', mapreduce: 'MapReduce', dummy: 'Dummy' };
const SUBS = { mongodb: 'aggregation pipeline', hive: 'HiveQL · ORC', pig: 'Pig Latin', mapreduce: 'Hadoop Streaming' };
const hex = (n) => '#' + (n ?? 0xffffff).toString(16).padStart(6, '0');
const ecol = (e) => hex(ENGINE_COLORS[e]);
const fmt = (n) => (n == null ? '—' : Number(n).toLocaleString('en-US'));
const sec = (n, d = 1) => (n == null ? '—' : `${Number(n).toFixed(d)} s`);
const esc = (s) => String(s ?? '').replace(/[&<>"]/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;' }[c]));
const engTag = (e) => `<span class="eng" style="--c:${ecol(e)}"><i></i>${NAMES[e] || e}</span>`;

async function api(path, opts = {}) {
  const res = await fetch(path, opts.body ? { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(opts.body) } : {});
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
  return data;
}

let toastTimer;
function toast(msg, kind = 'error') {
  const t = $('#toast');
  t.textContent = msg; t.className = 'toast' + (kind === 'info' ? ' info' : '');
  clearTimeout(toastTimer); toastTimer = setTimeout(() => t.classList.add('hidden'), 6000);
}

Chart.defaults.color = '#8b96b8';
Chart.defaults.borderColor = 'rgba(140,170,255,0.08)';
Chart.defaults.font.family = getComputedStyle(document.body).fontFamily;
Chart.defaults.font.size = 11;
Chart.defaults.plugins.legend.labels.boxWidth = 10;
Chart.defaults.animation.duration = 500;

// ---------------------------------------------------------------- state
const state = {
  engine: 'mongodb', batchSize: 100000, input: 'full',
  available: {}, status: null,
  job: null, offset: 0, lastBatches: 0, polling: false,
  view: 'run', selectedRun: null,
};

// ---------------------------------------------------------------- tabs
function showView(v) {
  state.view = v;
  $$('.tab').forEach((t) => t.classList.toggle('active', t.dataset.view === v));
  $$('.view').forEach((s) => s.classList.toggle('active', s.id === `view-${v}`));
  if (v === 'results') loadRuns('#res-run', state.selectedRun).then(renderResults);
  if (v === 'compare') loadCompare();
  if (v === 'database') loadRuns('#db-run', state.selectedRun).then(renderDb);
}
$$('.tab').forEach((t) => t.addEventListener('click', () => showView(t.dataset.view)));

// ---------------------------------------------------------------- status
async function refreshStatus() {
  try {
    const s = await api('/api/status');
    state.status = s; state.available = s.engines;
    const sv = s.services;
    const pill = (ok, name, title) => `<div class="pill ${ok ? 'ok' : ''}" title="${esc(title)}"><i></i>${name}</div>`;
    $('#services').innerHTML =
      pill(sv.postgres.ok, 'PostgreSQL', sv.postgres.ok ? `${sv.postgres.runs} runs stored` : sv.postgres.error) +
      pill(sv.mongodb.ok, 'MongoDB', sv.mongodb.target) +
      pill(sv.hive.ok, 'Hive / Hadoop', sv.hive.target) +
      (sv.hadoop ? pill(sv.hadoop.ok, 'Pig / MapReduce', sv.hadoop.target) : '');
    renderEngines();
    scene.setAvailability(s.engines);
    updateInputNote();
  } catch (e) {
    $('#services').innerHTML = `<div class="pill"><i></i>UI server unreachable</div>`;
  }
}

// ---------------------------------------------------------------- run view
function renderEngines() {
  $('#engine-grid').innerHTML = ENGINES.map((e) => `
    <button class="engine ${e === state.engine ? 'active' : ''} ${state.available[e] === false ? 'off' : ''}" data-engine="${e}" style="--c:${ecol(e)}">
      <div class="e-dot"></div><b>${NAMES[e]}</b><small>${SUBS[e]}</small>
    </button>`).join('');
  $$('.engine').forEach((b) => b.addEventListener('click', () => selectEngine(b.dataset.engine)));
}

function selectEngine(e) {
  if (state.job && state.job.status === 'running') return;
  state.engine = e;
  renderEngines(); scene.setEngine(e); updateCmd();
  if (typeof renderFlow2d === 'function' && !use3d) renderFlow2d();
}

$$('#batch-chips .chip').forEach((c) => c.addEventListener('click', () => {
  $$('#batch-chips .chip').forEach((x) => x.classList.remove('active'));
  c.classList.add('active');
  state.batchSize = Number(c.dataset.bs); $('#batch-size').value = state.batchSize; updateCmd();
}));
$('#batch-size').addEventListener('input', (e) => {
  state.batchSize = Number(e.target.value) || 1;
  $$('#batch-chips .chip').forEach((x) => x.classList.toggle('active', Number(x.dataset.bs) === state.batchSize));
  updateCmd();
});
$$('#input-seg button').forEach((b) => b.addEventListener('click', () => {
  $$('#input-seg button').forEach((x) => x.classList.remove('active'));
  b.classList.add('active'); state.input = b.dataset.input; updateCmd(); updateInputNote();
}));

function expectedBatches() {
  const recs = state.input === 'test' ? 63 : 3461613;
  return Math.ceil(recs / Math.max(1, state.batchSize));
}
function updateInputNote() {
  const s = state.status;
  let note;
  if (state.input === 'test') note = `spec/test.log · 63 lines · ${expectedBatches()} batch(es)`;
  else {
    const d = s?.data || [];
    const ok = d.length && d.every((f) => f.exists);
    note = ok ? `${d.map((f) => `${f.name} (${f.mb} MB)`).join(' + ')} · ≈${expectedBatches()} batches`
      : '⚠ NASA files not found in DATA_DIR — run scripts/get_data.sh';
  }
  $('#input-note').textContent = note;
}
function updateCmd() {
  const cmd = `python -m controller.main --pipeline ${state.engine} --batch-size ${state.batchSize}` + (state.input === 'test' ? ' --input spec/test.log' : '');
  $('#cmd-preview').textContent = cmd;
  updateInputNote();
}

// batch-time chart
const batchChart = new Chart($('#batch-chart'), {
  type: 'bar',
  data: { labels: [], datasets: [{ data: [], borderRadius: 3, backgroundColor: ecol('mongodb') }] },
  options: {
    maintainAspectRatio: false, animation: { duration: 250 },
    plugins: { legend: { display: false }, tooltip: { callbacks: { title: (i) => `batch ${i[0].label}`, label: (i) => `${i.raw.toFixed(3)} s` } } },
    scales: { x: { display: false }, y: { beginAtZero: true, ticks: { maxTicksLimit: 4 } } },
  },
});

const RING = 540.35;
function setRing(done, total) {
  const k = total ? Math.min(1, done / total) : 0;
  $('#ring-fg').style.strokeDashoffset = RING * (1 - k);
  $('#ring-num').textContent = done;
  $('#ring-sub').textContent = total ? `of ${total} batches` : 'batches';
}

const PHASES = ['setup', 'ingest', 'aggregate', 'load', 'done'];
function setPhaseUI(phase, status) {
  const idx = PHASES.indexOf(phase);
  $$('.phase').forEach((el) => {
    const i = PHASES.indexOf(el.dataset.phase);
    el.classList.toggle('active', status === 'running' && i === idx);
    el.classList.toggle('done', i < idx || (status === 'succeeded' && i <= idx));
    el.classList.toggle('failed', (status === 'failed' || status === 'stopped') && i === Math.max(idx, 0));
  });
  const labels = { setup: 'Setting up', ingest: 'Ingesting batches', aggregate: 'Running Q1 · Q2 · Q3', load: 'Loading PostgreSQL', done: 'Complete' };
  $('#phase-label').textContent = status === 'failed' ? 'Run failed' : status === 'stopped' ? 'Stopped' : (status === 'running' ? labels[phase] || 'Starting' : (phase === 'done' ? 'Complete' : 'Ready'));
  $('#phase-label').style.color = status === 'failed' || status === 'stopped' ? 'var(--bad)' : status === 'succeeded' ? 'var(--ok)' : 'var(--acc1)';
}

function resetLive() {
  $('#console').innerHTML = '';
  state.offset = 0; state.lastBatches = 0;
  setRing(0, expectedBatches());
  ['#st-records', '#st-parsed', '#st-malformed'].forEach((s) => ($(s).textContent = '0'));
  $('#st-run').textContent = '—'; $('#st-avg').textContent = '—'; $('#st-elapsed').textContent = '0.0 s';
  batchChart.data.labels = []; batchChart.data.datasets[0].data = [];
  batchChart.data.datasets[0].backgroundColor = ecol(state.engine); batchChart.update();
  $('#summary').classList.add('hidden');
  scene.reset();
}

function appendLog(lines) {
  if (!lines.length) return;
  const pre = $('#console');
  const atBottom = pre.scrollHeight - pre.scrollTop - pre.clientHeight < 40;
  const html = lines.map((l) => {
    let cls = '';
    if (/^\s*Batch\s+\d+/.test(l)) cls = 'ln-batch';
    else if (/complete|succeeded|PASS/i.test(l)) cls = 'ln-ok';
    else if (/error|traceback|failed|exception/i.test(l)) cls = 'ln-err';
    else if (/Run Summary|NASA ETL Pipeline Run/.test(l)) cls = 'ln-head';
    return `<span class="${cls}">${esc(l)}</span>`;
  }).join('\n');
  pre.insertAdjacentHTML('beforeend', (pre.innerHTML ? '\n' : '') + html);
  if (atBottom) pre.scrollTop = pre.scrollHeight;
}

$('#run-btn').addEventListener('click', async () => {
  if (state.job && state.job.status === 'running') return;
  if (state.available[state.engine] === false) { toast(`${NAMES[state.engine]} is not available in this checkout yet.`); return; }
  resetLive();
  try {
    const job = await api('/api/run', { body: { pipeline: state.engine, batch_size: state.batchSize, input: state.input } });
    state.job = job; state.offset = 0;
    $('#console-cmd').textContent = '$ ' + job.command;
    startPolling();
  } catch (e) { toast(e.message); }
});
$('#stop-btn').addEventListener('click', async () => { await api('/api/stop', { body: {} }).catch(() => {}); });

function setRunning(on) {
  $('#run-btn').disabled = on;
  $('#run-btn').classList.toggle('running', on);
  $('#run-label').textContent = on ? 'Running…' : 'Run pipeline';
  $('#stop-btn').classList.toggle('hidden', !on);
  $$('.engine').forEach((b) => (b.style.pointerEvents = on ? 'none' : ''));
}

function startPolling() {
  if (state.polling) return;
  state.polling = true; setRunning(true);
  const tick = async () => {
    try {
      const job = await api(`/api/job?offset=${state.offset}`);
      if (!job) { state.polling = false; setRunning(false); return; }
      state.job = job; state.offset = job.offset;
      appendLog(job.log);
      $('#console-cmd').textContent = '$ ' + job.command;
      $('#st-elapsed').textContent = `${job.elapsed.toFixed(1)} s`;
      const phase = job.status === 'running' ? (job.phase === 'starting' ? 'setup' : job.phase) : (job.status === 'succeeded' ? 'done' : job.phase);
      setPhaseUI(phase, job.status);
      if (scene.phase !== phase && job.status === 'running') scene.setPhase(phase);
      const expected = job.expected_records ? Math.ceil(job.expected_records / job.batch_size) : null;
      if (job.run_id) {
        $('#st-run').textContent = '#' + job.run_id;
        const p = await api(`/api/runs/${job.run_id}/progress`);
        const b = p.batches;
        const recs = b.reduce((s, x) => s + x.record_count, 0);
        $('#st-records').textContent = fmt(recs);
        $('#st-parsed').textContent = fmt(b.reduce((s, x) => s + x.parsed_count, 0));
        $('#st-malformed').textContent = fmt(b.reduce((s, x) => s + x.malformed_count, 0));
        $('#st-avg').textContent = b.length ? fmt(Math.round((recs / b.length) * 10) / 10) : '—';
        setRing(b.length, expected || b.length);
        if (b.length > state.lastBatches) {
          scene.addBatches(b.length - state.lastBatches);
          batchChart.data.labels = b.map((x) => x.batch_id);
          batchChart.data.datasets[0].data = b.map((x) => x.runtime_sec);
          batchChart.update();
          state.lastBatches = b.length;
        }
        if (job.status !== 'running') finishRun(job, p);
      } else if (expected) setRing(0, expected);
      if (job.status !== 'running') {
        if (!job.run_id) finishRun(job, null);
        state.polling = false; setRunning(false); return;
      }
    } catch (e) { /* transient */ }
    setTimeout(tick, 450);
  };
  tick();
}

function finishRun(job, p) {
  const ok = job.status === 'succeeded';
  scene.setPhase(ok ? 'done' : 'failed');
  setPhaseUI(ok ? 'done' : job.phase, job.status);
  if (!p || !p.run) { if (!ok) toast(`Run ${job.status}. See the controller output.`); return; }
  const r = p.run;
  state.selectedRun = r.run_id;
  $('#sum-status').textContent = r.status; $('#sum-status').className = 'badge ' + r.status;
  if (r.status !== 'succeeded') {
    const status = job.status === 'stopped' ? 'stopped' : r.status;
    $('#sum-status').textContent = status; $('#sum-status').className = 'badge failed';
    $('#sum-total').textContent = sec(job.elapsed, 1);
    $('#sum-stack').innerHTML = '';
    const msg = (r.error_message || '').trim().split('\n').filter(Boolean).slice(-2).join('\n') ||
      (job.status === 'stopped' ? 'Stopped from the UI.' : 'See the controller output.');
    $('#sum-rows').innerHTML = `<span style="grid-column:1/-1;white-space:pre-wrap;font:11.5px var(--mono);color:#ffb3c1">${esc(msg)}</span>`;
    $('#summary').classList.remove('hidden');
    return;
  }
  $('#sum-total').textContent = sec(r.runtime_sec, 2);
  const parts = [['Ingest', r.ingest_runtime_sec, ecol(r.pipeline)], ['Aggregate', r.aggregate_runtime_sec, '#8b5cff'], ['Load', r.load_runtime_sec, '#7cb7ff']];
  const tot = Number(r.runtime_sec) || 1;
  $('#sum-stack').innerHTML = parts.map(([, v, c]) => `<div style="width:${(100 * (Number(v) || 0)) / tot}%;background:${c}"></div>`).join('');
  const q = Object.fromEntries(p.queries.map((x) => [x.query_id, x]));
  $('#sum-rows').innerHTML = parts.map(([n, v, c]) => `<span><i style="background:${c}"></i>${n}</span><b>${sec(v, 2)}</b>`).join('') +
    ['q1', 'q2', 'q3'].map((k) => `<span>&nbsp;&nbsp;${k.toUpperCase()} · ${fmt(q[k]?.row_count)} rows</span><b>${sec(q[k]?.runtime_sec, 2)}</b>`).join('') +
    `<span>Records · parsed · malformed</span><b>${fmt(r.total_records)} · ${fmt(r.parsed_records)} · ${fmt(r.malformed_records)}</b>` +
    `<span>Batches · avg size</span><b>${fmt(r.num_batches)} · ${fmt(r.avg_batch_size)}</b>`;
  $('#summary').classList.remove('hidden');
  if (!ok) toast(`Run ${job.status}. See the controller output.`);
}
$('#go-results').addEventListener('click', () => showView('results'));
$('#go-db').addEventListener('click', () => showView('database'));

// ---------------------------------------------------------------- run lists
async function loadRuns(sel, preferred) {
  let runs = [];
  try { runs = await api('/api/runs'); } catch (e) { toast(e.message); }
  const el = $(sel);
  el.innerHTML = runs.length ? runs.map((r) => {
    const inp = r.inputs.join(' + ') === 'NASA_access_log_Jul95 + NASA_access_log_Aug95' ? 'full data' : r.inputs.join(', ');
    return `<option value="${r.run_id}">#${r.run_id} · ${NAMES[r.pipeline] || r.pipeline} · batch ${fmt(r.batch_size)} · ${inp} · ${r.status}${r.runtime_sec ? ' · ' + sec(r.runtime_sec) : ''}</option>`;
  }).join('') : '<option value="">no runs in PostgreSQL yet</option>';
  if (preferred && runs.some((r) => r.run_id === preferred)) el.value = preferred;
  return el.value ? Number(el.value) : null;
}

// ---------------------------------------------------------------- results view
const charts = {};
function chart(id, cfg) { if (charts[id]) charts[id].destroy(); charts[id] = new Chart(document.getElementById(id), cfg); return charts[id]; }

$('#res-run').addEventListener('change', (e) => { state.selectedRun = Number(e.target.value); renderResults(); });
$('#res-refresh').addEventListener('click', () => loadRuns('#res-run', state.selectedRun).then(renderResults));

async function renderResults() {
  const id = Number($('#res-run').value);
  const body = $('#res-body');
  if (!id) { body.innerHTML = '<div class="empty">No runs stored yet. Start one from the Run tab.</div>'; return; }
  state.selectedRun = id;
  let d;
  try { d = await api(`/api/runs/${id}`); } catch (e) { toast(e.message); return; }
  const r = d.run, c = ecol(r.pipeline);
  const q = Object.fromEntries(d.queries.map((x) => [x.query_id, x]));
  const tot = Number(r.runtime_sec) || 1;
  body.innerHTML = `
    <div class="cards">
      <div class="card hero" style="--c:${c}"><span>Run #${r.run_id} · ${esc(d.inputs.join(' + '))}</span>
        <div class="engine-tag" style="--c:${c}"><i></i>${NAMES[r.pipeline] || r.pipeline}</div>
        <small>batch size ${fmt(r.batch_size)} · <span class="badge ${r.status}">${r.status}</span></small></div>
      <div class="card"><span>Total runtime</span><b>${sec(r.runtime_sec, 2)}</b><small>first read → results committed</small></div>
      <div class="card"><span>Records</span><b>${fmt(r.total_records)}</b><small><span class="ok">${fmt(r.parsed_records)} parsed</span> · <span class="warn">${fmt(r.malformed_records)} malformed</span></small></div>
      <div class="card"><span>Batches</span><b>${fmt(r.num_batches)}</b><small>avg ${fmt(r.avg_batch_size)} records · results batch ${d.result_batch_id ?? '—'}</small></div>
      <div class="card"><span>Ingest · Aggregate · Load</span>
        <div class="stack" style="margin:10px 0 6px">
          <div style="width:${(100 * r.ingest_runtime_sec) / tot}%;background:${c}"></div>
          <div style="width:${(100 * r.aggregate_runtime_sec) / tot}%;background:#8b5cff"></div>
          <div style="width:${(100 * r.load_runtime_sec) / tot}%;background:#7cb7ff"></div></div>
        <small>${sec(r.ingest_runtime_sec)} · ${sec(r.aggregate_runtime_sec)} · ${sec(r.load_runtime_sec, 3)}</small></div>
    </div>

    <div class="panel" style="margin-top:16px">
      <div class="panel-title">Queries · execution metadata <span class="muted">etl_query_runs</span></div>
      <div class="table-wrap"><table>
        <tr><th>Query</th><th>Pipeline</th><th class="num">Runtime (s)</th><th class="num">Batch ID</th><th class="num">Batch size</th><th class="num">Avg batch size</th><th class="num">Rows</th></tr>
        ${[['q1', 'Q1 Daily Traffic Summary'], ['q2', 'Q2 Top Requested Resources'], ['q3', 'Q3 Hourly Error Analysis']].map(([k, n]) => `
        <tr><td>${n}</td><td>${engTag(r.pipeline)}</td><td class="num">${q[k] ? Number(q[k].runtime_sec).toFixed(3) : '—'}</td><td class="num">${d.result_batch_id ?? '—'}</td>
        <td class="num">${fmt(r.batch_size)}</td><td class="num">${fmt(r.avg_batch_size)}</td><td class="num">${fmt(q[k]?.row_count)}</td></tr>`).join('')}
      </table></div>
    </div>

    <div class="res-grid" style="margin-top:16px">
      <div class="panel">
        <div class="qtabs">
          <button class="qtab active" data-q="q1">Q1 · Daily traffic</button>
          <button class="qtab" data-q="q2">Q2 · Top 20 resources</button>
          <button class="qtab" data-q="q3">Q3 · Hourly errors</button>
        </div>
        <div id="q-area"></div>
      </div>
      <div class="panel">
        <div class="panel-title">Time per batch <span class="muted">etl_batches · ${fmt(d.batches.length)} batches</span></div>
        <div class="chart-box"><canvas id="c-batches"></canvas></div>
        <div class="panel-title">Malformed samples <span class="muted">etl_malformed_samples</span></div>
        <div class="table-wrap" style="max-height:200px"><table>
          <tr><th class="num">Batch</th><th class="num">Line</th><th>Raw line</th></tr>
          ${d.malformed.length ? d.malformed.map((m) => `<tr><td class="num">${m.batch_id}</td><td class="num">${fmt(m.line_no)}</td><td class="path">${esc(m.raw_line) || '<span class="muted">(empty line)</span>'}</td></tr>`).join('') : '<tr><td colspan="3" class="muted">none</td></tr>'}
        </table></div>
      </div>
    </div>`;

  chart('c-batches', {
    type: 'bar',
    data: { labels: d.batches.map((b) => b.batch_id), datasets: [{ label: 'seconds', data: d.batches.map((b) => b.runtime_sec), backgroundColor: c, borderRadius: 3 }] },
    options: { maintainAspectRatio: false, plugins: { legend: { display: false } }, scales: { x: { title: { display: true, text: 'batch id' } }, y: { beginAtZero: true, title: { display: true, text: 'seconds' } } } },
  });

  const renderQ = (k) => {
    $$('.qtab').forEach((t) => t.classList.toggle('active', t.dataset.q === k));
    const area = $('#q-area');
    const rows = d.results[k];
    if (k === 'q1') {
      area.innerHTML = `<div class="q-desc">Requests and bytes per (log_date, status_code) · ${fmt(rows.length)} rows</div>
        <div class="chart-box"><canvas id="c-q"></canvas></div>
        <div class="table-wrap" style="max-height:220px"><table><tr><th>log_date</th><th class="num">status</th><th class="num">request_count</th><th class="num">total_bytes</th></tr>
        ${rows.map((x) => `<tr><td>${x.log_date}</td><td class="num">${x.status_code}</td><td class="num">${fmt(x.request_count)}</td><td class="num">${fmt(x.total_bytes)}</td></tr>`).join('')}</table></div>`;
      const days = [...new Set(rows.map((x) => x.log_date))];
      const cls = [['2xx', 200, '#34d98a'], ['3xx', 300, '#5b9dff'], ['4xx', 400, '#ffb547'], ['5xx', 500, '#ff5c7a']];
      chart('c-q', {
        type: 'bar',
        data: { labels: days.map((x) => x.slice(5)), datasets: cls.map(([n, base, col]) => ({ label: n, backgroundColor: col, borderRadius: 2,
          data: days.map((day) => rows.filter((x) => x.log_date === day && x.status_code >= base && x.status_code < base + 100).reduce((s, x) => s + x.request_count, 0)) })) },
        options: { maintainAspectRatio: false, scales: { x: { stacked: true, ticks: { maxRotation: 0, autoSkip: true, maxTicksLimit: 14 } }, y: { stacked: true, title: { display: true, text: 'requests' } } } },
      });
    } else if (k === 'q2') {
      area.innerHTML = `<div class="q-desc">Top 20 resource paths by request count (ties: path ascending)</div>
        <div class="chart-box tall"><canvas id="c-q"></canvas></div>
        <div class="table-wrap" style="max-height:220px"><table><tr><th class="num">rank</th><th>resource_path</th><th class="num">requests</th><th class="num">total_bytes</th><th class="num">distinct hosts</th></tr>
        ${rows.map((x) => `<tr><td class="num">${x.rank}</td><td class="path" title="${esc(x.resource_path)}">${esc(x.resource_path)}</td><td class="num">${fmt(x.request_count)}</td><td class="num">${fmt(x.total_bytes)}</td><td class="num">${fmt(x.distinct_host_count)}</td></tr>`).join('')}</table></div>`;
      chart('c-q', {
        type: 'bar',
        data: { labels: rows.map((x) => x.resource_path.length > 38 ? '…' + x.resource_path.slice(-37) : x.resource_path),
          datasets: [{ label: 'requests', data: rows.map((x) => x.request_count), backgroundColor: rows.map((_, i) => `hsla(${265 - i * 6}, 85%, ${68 - i}%, .9)`), borderRadius: 4 },
            { label: 'distinct hosts', data: rows.map((x) => x.distinct_host_count), backgroundColor: 'rgba(67,224,255,.55)', borderRadius: 4 }] },
        options: { indexAxis: 'y', maintainAspectRatio: false, scales: { y: { ticks: { font: { family: 'ui-monospace, Menlo, Consolas, monospace', size: 10 } } } } },
      });
    } else {
      const top = [...rows].sort((a, b) => b.error_request_count - a.error_request_count).slice(0, 12);
      area.innerHTML = `<div class="q-desc">Error rate (status 400–599) per date × hour · ${fmt(rows.length)} rows</div>
        <div class="heat"><canvas id="c-heat"></canvas></div>
        <div class="legend">error rate 0 <div class="grad"></div> <span id="heat-max"></span></div>
        <div class="table-wrap" style="max-height:220px"><table><tr><th>log_date</th><th class="num">hour</th><th class="num">errors</th><th class="num">total</th><th class="num">error_rate</th><th class="num">error hosts</th></tr>
        ${top.map((x) => `<tr><td>${x.log_date}</td><td class="num">${String(x.log_hour).padStart(2, '0')}</td><td class="num">${fmt(x.error_request_count)}</td><td class="num">${fmt(x.total_request_count)}</td><td class="num">${Number(x.error_rate).toFixed(4)}</td><td class="num">${fmt(x.distinct_error_hosts)}</td></tr>`).join('')}</table></div>`;
      drawHeat($('#c-heat'), rows);
    }
  };
  $$('.qtab').forEach((t) => t.addEventListener('click', () => renderQ(t.dataset.q)));
  renderQ('q1');
}

function heatColor(t) {
  const stops = [[13, 26, 58], [42, 111, 219], [67, 224, 255], [255, 181, 71], [255, 92, 122]];
  const x = Math.min(0.9999, Math.max(0, t)) * (stops.length - 1), i = Math.floor(x), f = x - i;
  const a = stops[i], b = stops[i + 1];
  return `rgb(${a.map((v, k) => Math.round(v + (b[k] - v) * f)).join(',')})`;
}
function drawHeat(canvas, rows) {
  const dpr = window.devicePixelRatio || 1;
  const W = canvas.clientWidth, H = canvas.clientHeight;
  canvas.width = W * dpr; canvas.height = H * dpr;
  const g = canvas.getContext('2d'); g.scale(dpr, dpr);
  const days = [...new Set(rows.map((r) => r.log_date))];
  const max = Math.max(...rows.map((r) => Number(r.error_rate)), 0.0001);
  const pad = { l: 44, t: 6, r: 6, b: 18 };
  const cw = (W - pad.l - pad.r) / 24, ch = (H - pad.t - pad.b) / Math.max(1, days.length);
  g.fillStyle = '#0a1024'; g.fillRect(pad.l, pad.t, W - pad.l - pad.r, H - pad.t - pad.b);
  const idx = Object.fromEntries(days.map((d, i) => [d, i]));
  for (const r of rows) {
    g.fillStyle = heatColor(Math.sqrt(Number(r.error_rate) / max));
    g.fillRect(pad.l + r.log_hour * cw + 0.5, pad.t + idx[r.log_date] * ch + 0.5, cw - 1, Math.max(1, ch - 1));
  }
  g.fillStyle = '#8b96b8'; g.font = '10px ' + getComputedStyle(document.body).fontFamily;
  for (let h = 0; h < 24; h += 3) g.fillText(String(h).padStart(2, '0'), pad.l + h * cw + 2, H - 5);
  const step = Math.max(1, Math.ceil(days.length / 10));
  days.forEach((d, i) => { if (i % step === 0) g.fillText(d.slice(5), 4, pad.t + i * ch + ch / 2 + 3); });
  const m = $('#heat-max'); if (m) m.textContent = max.toFixed(4);
}

// ---------------------------------------------------------------- compare view
let bars;
let cmpRows = [];
let metric = 'runtime_sec';
$$('#metric-seg button').forEach((b) => b.addEventListener('click', () => {
  $$('#metric-seg button').forEach((x) => x.classList.remove('active'));
  b.classList.add('active'); metric = b.dataset.metric;
  $('#metric-name').textContent = `(${b.textContent.toLowerCase()}, seconds)`;
  bars.setData(cmpRows, metric);
}));
$('#cmp-refresh').addEventListener('click', loadCompare);

async function loadCompare() {
  if (!bars) try { bars = new Bars3D($('#bars3d'), {
    onHover: showTip,
    legend: (engines) => { $('#bars-legend').innerHTML = engines.map((e) => `<span><i style="background:${ecol(e)}"></i>${NAMES[e]}</span>`).join('') + '<span class="muted">★ fastest at that batch size</span>'; },
  }); } catch (err) { console.error(err); bars = { setData() {} }; $('#bars3d').innerHTML = '<div class="empty" style="margin:40px">3D chart unavailable (WebGL could not start). The table below has the same numbers.</div>'; }
  try { cmpRows = (await api('/api/compare')).rows; } catch (e) { toast(e.message); return; }
  bars.setData(cmpRows, metric);
  const best = {};
  cmpRows.forEach((r) => { if (!(r.batch_size in best) || r.runtime_sec < best[r.batch_size]) best[r.batch_size] = r.runtime_sec; });
  $('#cmp-table').innerHTML = cmpRows.length ? `<table>
    <tr><th class="num">Batch size</th><th>Pipeline</th><th class="num">Run</th><th class="num">Batches</th><th class="num">Total</th><th class="num">Ingest</th><th class="num">Aggregate</th><th class="num">Load</th><th class="num">Q1</th><th class="num">Q2</th><th class="num">Q3</th><th class="num">vs fastest</th></tr>
    ${cmpRows.map((r) => `<tr class="${r.runtime_sec === best[r.batch_size] ? 'best' : ''}"><td class="num">${fmt(r.batch_size)}</td><td>${engTag(r.pipeline)}</td><td class="num">${r.run_id}</td><td class="num">${r.num_batches}</td>
      <td class="num"><b>${Number(r.runtime_sec).toFixed(1)}</b></td><td class="num">${Number(r.ingest_runtime_sec).toFixed(1)}</td><td class="num">${Number(r.aggregate_runtime_sec).toFixed(1)}</td><td class="num">${Number(r.load_runtime_sec).toFixed(3)}</td>
      <td class="num">${r.q1 != null ? Number(r.q1).toFixed(2) : '—'}</td><td class="num">${r.q2 != null ? Number(r.q2).toFixed(2) : '—'}</td><td class="num">${r.q3 != null ? Number(r.q3).toFixed(2) : '—'}</td>
      <td class="num">${r.vs_fastest ? r.vs_fastest.toFixed(2) + '×' : '—'}</td></tr>`).join('')}</table>`
    : '<div class="empty">No succeeded full-data runs in PostgreSQL yet.</div>';
}

function showTip(row, px) {
  const tip = $('#bars-tip');
  if (!row) { tip.classList.add('hidden'); return; }
  tip.innerHTML = `<b style="color:${ecol(row.pipeline)}">${NAMES[row.pipeline]}</b> · batch ${fmt(row.batch_size)} · run #${row.run_id}
    <div class="row">Total<em>${sec(row.runtime_sec, 2)}</em></div>
    <div class="row">Ingest<em>${sec(row.ingest_runtime_sec, 2)}</em></div>
    <div class="row">Aggregate<em>${sec(row.aggregate_runtime_sec, 2)}</em></div>
    <div class="row">Load<em>${sec(row.load_runtime_sec, 3)}</em></div>
    <div class="row">Batches<em>${row.num_batches}</em></div>
    <div class="row">vs fastest<em>${row.vs_fastest ? row.vs_fastest.toFixed(2) + '×' : '—'}</em></div>`;
  tip.classList.remove('hidden');
  if (px) { tip.style.left = Math.min(px[0] + 18, $('#bars3d').clientWidth - 220) + 'px'; tip.style.top = (px[1] + 54) + 'px'; }
}

$('#eq-btn').addEventListener('click', async () => {
  const box = $('#eq-body');
  box.innerHTML = '<div class="empty">Comparing stored results in PostgreSQL…</div>';
  try {
    const d = await api('/api/equivalence', { body: { reference: 'mongodb' } });
    if (!d.results.length) { box.innerHTML = '<div class="empty">Nothing to compare: need a MongoDB run and at least one other engine on the full data.</div>'; return; }
    box.innerHTML = d.results.map((x, i) => `
      <div class="eq-card ${x.passed ? 'pass' : 'fail'}" style="animation-delay:${i * 0.08}s">
        <div class="eq-head">${engTag(x.b.pipeline)} <span class="muted">run #${x.b.run_id} vs ${NAMES[x.a.pipeline]} #${x.a.run_id} · batch ${fmt(x.b.batch_size)}</span>
          <span class="verdict badge ${x.passed ? '' : 'failed'}">${x.passed ? 'PASS' : 'FAIL'}</span></div>
        <div class="eq-checks">${x.checks.map((c) => `<span class="${c.passed ? 'p' : 'f'}">${c.passed ? '✓' : '✗'}</span><span>${esc(c.name)}</span><em>${esc(c.summary)}</em>`).join('')}</div>
      </div>`).join('');
  } catch (e) { box.innerHTML = `<div class="empty">${esc(e.message)}</div>`; }
});

// ---------------------------------------------------------------- database view
const TABLES = [
  ['etl_runs', 'run metadata · runtimes', 'run_id, pipeline, batch_size, status, records, num_batches, avg_batch_size, runtime, ingest, aggregate, load'],
  ['etl_batches', 'one row per batch', '(run_id, batch_id), record/parsed/malformed_count, first_line_no, runtime'],
  ['etl_query_runs', 'per-query runtime', 'run_id, pipeline, query_id, runtime_sec, row_count'],
  ['etl_malformed_samples', '≤ 5 per batch', 'run_id, batch_id, line_no, raw_line'],
  ['q1_daily_traffic', 'Q1 result', 'pipeline, run_id, batch_id, executed_at, log_date, status_code, request_count, total_bytes'],
  ['q2_top_resources', 'Q2 result', 'pipeline, run_id, batch_id, executed_at, rank, resource_path, request_count, total_bytes, distinct_host_count'],
  ['q3_hourly_errors', 'Q3 result', 'pipeline, run_id, batch_id, executed_at, log_date, log_hour, error/total counts, error_rate, distinct_error_hosts'],
];
let dbTable = 'etl_runs';
$('#db-run').addEventListener('change', (e) => { state.selectedRun = Number(e.target.value); renderDb(); });

async function renderDb() {
  const id = Number($('#db-run').value);
  if (!id) { $('#db-sql').textContent = 'No runs stored yet.'; $('#db-table').innerHTML = ''; return; }
  let d;
  try { d = await api(`/api/sql?run_id=${id}&table=${dbTable}`); } catch (e) { toast(e.message); return; }
  $('#schema').innerHTML = TABLES.map(([t, sub, cols]) => `
    <div class="tbl ${t === dbTable ? 'active' : ''} ${t.startsWith('q') ? 'result' : ''}" data-t="${t}">
      <div class="tbl-head">${t}<em>${fmt(d.counts[t])} ${d.counts[t] === 1 ? 'row' : 'rows'}</em></div>
      <div class="tbl-cols">${sub} · ${cols}</div></div>`).join('');
  $$('.tbl').forEach((el) => el.addEventListener('click', () => { dbTable = el.dataset.t; renderDb(); }));
  $('#db-tables').innerHTML = TABLES.map(([t]) => `<button class="chip ${t === dbTable ? 'active' : ''}" data-t="${t}">${t}</button>`).join('');
  $$('#db-tables .chip').forEach((el) => el.addEventListener('click', () => { dbTable = el.dataset.t; renderDb(); }));
  const kw = /\b(SELECT|FROM|WHERE|ORDER BY|AND|LIMIT)\b/g;
  $('#db-sql').innerHTML = `<span class="prompt">nasa_analytics=#</span> ` + esc(d.sql).replace(kw, '<span class="kw">$1</span>');
  const cols = d.rows.length ? Object.keys(d.rows[0]) : [];
  const numeric = (v) => typeof v === 'number';
  $('#db-table').innerHTML = d.rows.length ? `<table><tr>${cols.map((c) => `<th>${c}</th>`).join('')}</tr>
    ${d.rows.map((r) => `<tr>${cols.map((c) => `<td class="${numeric(r[c]) ? 'num' : c === 'resource_path' || c === 'raw_line' ? 'path' : ''}">${c === 'pipeline' ? `<span class="eng" style="--c:${ecol(r[c])}"><i></i>${esc(r[c])}</span>` : numeric(r[c]) ? (Number.isInteger(r[c]) ? fmt(r[c]) : r[c]) : esc(r[c])}</td>`).join('')}</tr>`).join('')}</table>
    <div class="muted" style="padding:8px 12px">(${fmt(d.rows.length)} of ${fmt(d.counts[dbTable])} rows shown)</div>`
    : '<div class="empty">0 rows for this run.</div>';
}

// ---------------------------------------------------------------- boot
// If the browser cannot start WebGL (hardware acceleration off, old driver), keep the rest
// of the page working and say so in the 3D area instead of failing the whole page.
function noScene(err) {
  console.error('3D view unavailable:', err);
  $('#scene').innerHTML = `<div class="empty" style="margin:60px auto;max-width:520px">3D view unavailable in this browser (WebGL could not start).<br>
    Turn on <b>hardware acceleration</b> in the browser settings and reload. Everything else on this page still works.</div>`;
  const nop = () => {};
  return { phase: 'idle', setEngine: nop, setPhase(p) { this.phase = p; }, setAvailability: nop, addBatches: nop, reset: nop };
}
let scene;
try { scene = new PipelineScene($('#scene'), { onEngineClick: selectEngine }); } catch (err) { scene = noScene(err); }

// ---------------------------------------------------------------- 3D on/off (plain 2D flow when off)
function renderFlow2d() {
  const ph = scene.phase;
  const on = (k) => ({ src: ['setup', 'ingest'], ctrl: ['setup', 'ingest'], eng: ['ingest', 'aggregate'], pg: ['load', 'done'], rep: ['done'] }[k].includes(ph) ? 'on' : '');
  $('#flow2d').innerHTML = `
    <div class="node ${on('src')}"><b>NASA logs</b><small>Jul95 + Aug95</small></div><span class="arrow">→</span>
    <div class="node ${on('ctrl')}"><b>Controller</b><small>batcher · timer</small></div><span class="arrow">→</span>
    <div class="node ${on('eng')}" style="--c:${ecol(state.engine)}"><b style="color:${ecol(state.engine)}">${NAMES[state.engine]}</b><small>process_batch · finalize</small></div><span class="arrow">→</span>
    <div class="node ${on('pg')}"><b>PostgreSQL</b><small>7 tables</small></div><span class="arrow">→</span>
    <div class="node ${on('rep')}"><b>report.py</b><small>runtime · batches</small></div>`;
}
// 3D is off by default (it is slow on integrated graphics); the button turns it on
let use3d = false;
try { use3d = localStorage.getItem('etl-ui-3d-v2') === 'on'; } catch (e) { /* storage unavailable */ }
function apply3d() {
  if (scene.setEnabled) scene.setEnabled(use3d);
  $('#scene-wrap').classList.toggle('no3d', !use3d);
  $('#toggle3d').textContent = use3d ? '3D: on' : '3D: off';
  $('.scene-hint').style.display = use3d ? '' : 'none';
  renderFlow2d();
}
$('#toggle3d').addEventListener('click', () => {
  use3d = !use3d;
  try { localStorage.setItem('etl-ui-3d-v2', use3d ? 'on' : 'off'); } catch (e) { /* ignore */ }
  apply3d();
});
apply3d();
setInterval(() => { if (!use3d && state.view === 'run') renderFlow2d(); }, 500);
updateCmd();
renderEngines();
setRing(0, expectedBatches());
setPhaseUI('setup', 'idle');
refreshStatus().then(async () => {
  const job = state.status?.job;
  if (job) {
    state.engine = job.pipeline; renderEngines(); scene.setEngine(job.pipeline);
    $('#console-cmd').textContent = '$ ' + job.command;
    if (job.status === 'running') startPolling();
    else {
      // show the last run again after a page reload
      const full = await api('/api/job?offset=0').catch(() => null);
      if (full) { appendLog(full.log); state.offset = full.offset; }
      if (full?.run_id) {
        const p = await api(`/api/runs/${full.run_id}/progress`).catch(() => null);
        if (p) {
          const b = p.batches;
          setRing(b.length, b.length);
          $('#st-run').textContent = '#' + full.run_id;
          $('#st-elapsed').textContent = `${full.elapsed.toFixed(1)} s`;
          $('#st-records').textContent = fmt(b.reduce((s, x) => s + x.record_count, 0));
          $('#st-parsed').textContent = fmt(b.reduce((s, x) => s + x.parsed_count, 0));
          $('#st-malformed').textContent = fmt(b.reduce((s, x) => s + x.malformed_count, 0));
          $('#st-avg').textContent = fmt(p.run?.avg_batch_size);
          batchChart.data.labels = b.map((x) => x.batch_id);
          batchChart.data.datasets[0].data = b.map((x) => x.runtime_sec);
          batchChart.data.datasets[0].backgroundColor = ecol(full.pipeline);
          batchChart.update();
          state.lastBatches = b.length;
          finishRun(full, p);
        }
      }
    }
  }
});
setInterval(refreshStatus, 5000);
window.addEventListener('resize', () => { if (state.view === 'results' && $('#c-heat')) renderResults(); });
