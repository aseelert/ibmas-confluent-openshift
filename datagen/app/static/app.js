let jobId = null, poll = null, autoTimer = null;
const $ = id => document.getElementById(id);
const esc = s => String(s ?? '').replace(/[&<>"]/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));
const j = async (url, opt) => { const r = await fetch(url, opt); const t = await r.text(); let b; try { b = JSON.parse(t) } catch { b = {detail: t} }
  if (!r.ok) throw new Error(b.detail || r.statusText); return b };
const post = (url, body) => j(url, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body || {})});

document.querySelectorAll('#tabs button').forEach(b => b.onclick = () => {
  document.querySelectorAll('#tabs button').forEach(x => x.classList.toggle('on', x === b));
  document.querySelectorAll('.panel').forEach(p => p.classList.toggle('on', p.id === 'tab-' + b.dataset.tab));
  if (b.dataset.tab === 'runs') loadRuns();
});

// ---- targets ---------------------------------------------------------------------------------------------------------
async function loadTargets() {
  try {
    const d = await j('/api/targets'); $('podName').textContent = d.pod;
    const names = {postgres: 'PostgreSQL', kafka: 'Kafka', oracle: 'Oracle'};
    $('targets').innerHTML = Object.entries(d.targets).map(([k, v]) => {
      const cls = !v.enabled ? 'off' : v.ok ? 'ok' : 'bad';
      return `<div class="card"><h3>${names[k]}<span class="dot ${cls}"></span></h3><p>${!v.enabled ? 'not enabled in this deployment' : esc(v.message)}</p></div>`;
    }).join('');
    for (const k of ['postgres', 'kafka', 'oracle']) {
      const t = d.targets[k], on = t.enabled && t.ok;
      const b = $('send' + {postgres: 'Postgres', kafka: 'Kafka', oracle: 'Oracle'}[k]); if (b) b.disabled = !on;
      const cb = document.querySelector(`.ssink[value=${k}]`); if (cb) { cb.disabled = !t.enabled; if (!t.enabled) cb.checked = false; }
    }
    $('kafkaFormat').disabled = !(d.targets.kafka.enabled && d.targets.kafka.ok);
  } catch (e) { $('targets').innerHTML = `<div class="card"><p>Cannot read targets: ${esc(e.message)}</p></div>`; }
}

// ---- generate --------------------------------------------------------------------------------------------------------
function formData(preview) {
  const n = id => parseFloat($(id).value) || 0;
  return {locale: document.querySelector('input[name=locale]:checked').value,
    record_count: preview ? 10 : Math.max(10, Math.min(100000, parseInt($('record_count').value) || 10)),
    quality_rules: {missing_emails: n('missing_emails'), malformed_emails: n('malformed_emails'),
                    missing_marital_status: n('missing_marital_status'), out_of_range_ages: n('out_of_range_ages')}};
}
async function startGeneration(preview) {
  clearInterval(poll); $('result').classList.add('hidden'); $('sendLog').innerHTML = '';
  $('progress').classList.remove('hidden'); setBar(0); $('genBtn').disabled = true;
  try {
    const s = await post('/generate', formData(preview)); jobId = s.job_id;
    poll = setInterval(async () => {
      try {
        const st = await j('/status/' + jobId); setBar(st.progress);
        if (st.status === 'completed') { clearInterval(poll); $('genBtn').disabled = false; showResult(st); }
        if (st.status === 'failed') { clearInterval(poll); $('genBtn').disabled = false; $('progressText').textContent = 'Generation failed: ' + (st.error || 'see pod log'); }
      } catch (e) { clearInterval(poll); $('genBtn').disabled = false; $('progressText').textContent = e.message; }
    }, 600);
  } catch (e) { $('genBtn').disabled = false; $('progressText').textContent = 'Error: ' + e.message; }
}
const setBar = p => { $('bar').style.width = p + '%'; $('progressText').textContent = Math.round(p) + '%'; };

async function showResult(st) {
  $('result').classList.remove('hidden');
  const gov = st.governance || {};
  $('kpis').innerHTML = `<div><b>${st.customers}</b><span>customers</span></div><div><b>${st.policies}</b><span>policies</span></div>` +
    (Object.keys(gov).length ? Object.entries(gov).map(([k, v]) => `<div><b>${v}</b><span>${esc(k)}</span></div>`).join('') : '<div><b>0</b><span>governance issues</span></div>');
  $('downloads').innerHTML = ['customers', 'policies'].map(k => `<a class="btn" href="/download/${jobId}/${k}">Download ${k}.csv</a>`).join('') +
    `<a class="btn" href="/download/${jobId}">Download ZIP</a>`;
  formatWarn();
  const p = await j(`/preview/${jobId}?limit=10`);
  const table = (rows) => rows.length ? '<tr>' + Object.keys(rows[0]).map(k => `<th>${esc(k)}</th>`).join('') + '</tr>' +
    rows.map(r => '<tr>' + Object.values(r).map(v => `<td>${esc(v)}</td>`).join('') + '</tr>').join('') : '';
  $('pvC').innerHTML = table(p.customers); $('pvP').innerHTML = table(p.policies);
}
function formatWarn() {
  const s = $('kafkaFormat'); $('formatWarn').classList.toggle('hidden', !(s.dataset.configured === 'avro' && s.value === 'json'));
}
async function send(sink) {
  const btn = $('send' + {postgres: 'Postgres', kafka: 'Kafka', oracle: 'Oracle'}[sink]); const label = btn.textContent;
  btn.disabled = true; btn.textContent = 'Sending ...';
  try {
    const r = await post(`/send/${sink}/${jobId}`, sink === 'kafka' ? {message_format: $('kafkaFormat').value} : {});
    $('sendLog').insertAdjacentHTML('afterbegin', `<div class="msg ${r.ok ? 'ok' : 'bad'}"><b>${sink}</b>: ${esc(r.message)}${r.errors && r.errors.length ? '<br>' + r.errors.map(esc).join('<br>') : ''}</div>`);
  } catch (e) { $('sendLog').insertAdjacentHTML('afterbegin', `<div class="msg bad"><b>${sink}</b>: ${esc(e.message)}</div>`); }
  btn.textContent = label; btn.disabled = false; loadTargets();
}

// ---- stream ----------------------------------------------------------------------------------------------------------
async function streamOnce() {
  const sinks = [...document.querySelectorAll('.ssink:checked')].map(c => c.value);
  if (!sinks.length) { $('streamLog').innerHTML = '<div class="msg warn">Select at least one target.</div>'; return; }
  try {
    const r = await post('/api/stream/run', {sinks, customers: parseInt($('sCust').value) || 0, updates: parseInt($('sUpd').value) || 0});
    const txt = r.results.map(x => `${x.sink}: ${x.ok ? 'ok' : 'FAILED'} (${esc(x.message)})`).join(' &middot; ');
    $('streamLog').insertAdjacentHTML('afterbegin', `<div class="msg ${r.ok ? 'ok' : 'bad'}">${new Date().toLocaleTimeString()} pod ${esc(r.pod)}: +${r.customers} customers, ${r.updates} updates, ${r.deleted || 0} trimmed in ${r.duration_ms} ms<br>${txt}</div>`);
    while ($('streamLog').children.length > 30) $('streamLog').lastChild.remove();
  } catch (e) { $('streamLog').insertAdjacentHTML('afterbegin', `<div class="msg bad">${esc(e.message)}</div>`); }
}
function toggleAuto() {
  if (autoTimer) { clearInterval(autoTimer); autoTimer = null; $('autoBtn').textContent = 'Start auto-run every 10 s (this browser)'; return; }
  streamOnce(); autoTimer = setInterval(streamOnce, 10000); $('autoBtn').textContent = 'Stop auto-run';
}

// ---- validate / runs -------------------------------------------------------------------------------------------------
async function validate() {
  $('valBtn').disabled = true; $('valSummary').innerHTML = 'Running ...'; $('valTable').innerHTML = '';
  try {
    const r = await j('/api/validate?canary=' + $('canary').checked);
    $('valSummary').innerHTML = `<div><b style="color:${r.ok ? 'var(--ok)' : 'var(--bad)'}">${r.ok ? 'PASSED' : 'FAILED'}</b><span>${r.duration_ms} ms, pod ${esc(r.pod)}</span></div>` +
      ['pass', 'warn', 'fail', 'skip'].map(k => `<div><b>${r.counts[k]}</b><span>${k}</span></div>`).join('');
    let last = '', rows = '<tr><th>Group</th><th>Check</th><th>Status</th><th>Detail</th></tr>';
    r.checks.forEach(c => { rows += `<tr><td>${c.group !== last ? esc(c.group) : ''}</td><td>${esc(c.name)}</td><td><span class="badge b-${c.status}">${c.status}</span></td><td style="white-space:normal">${esc(c.detail)}</td></tr>`; last = c.group; });
    $('valTable').innerHTML = rows;
  } catch (e) { $('valSummary').innerHTML = `<div class="msg bad">${esc(e.message)}</div>`; }
  $('valBtn').disabled = false;
}
async function loadRuns() {
  const r = await j('/api/runs?limit=40');
  $('runStats').innerHTML = r.stats ? `<div><b>${r.stats.customers}</b><span>customers in PostgreSQL</span></div><div><b>${r.stats.policies}</b><span>policies</span></div>
    <div><b>${r.stats.runs_last_hour}</b><span>runs last hour</span></div><div><b style="color:${r.stats.failed_last_hour ? 'var(--bad)' : 'inherit'}">${r.stats.failed_last_hour}</b><span>failed</span></div>` : (r.error ? esc(r.error) : 'PostgreSQL is not enabled');
  $('runTable').innerHTML = '<tr><th>#</th><th>Started</th><th>Pod</th><th>Trigger</th><th>Sinks</th><th>Cust</th><th>Upd</th><th>ms</th><th>OK</th><th>Error</th></tr>' +
    r.runs.map(x => `<tr><td>${x.run_id}</td><td>${new Date(x.started_at).toLocaleTimeString()}</td><td>${esc(x.pod)}</td><td>${esc(x.trigger)}</td><td>${esc(x.sinks)}</td><td>${x.customers}</td><td>${x.updates}</td><td>${x.duration_ms}</td><td><span class="badge b-${x.ok ? 'pass' : 'fail'}">${x.ok ? 'ok' : 'fail'}</span></td><td style="white-space:normal">${esc(x.error)}</td></tr>`).join('');
}
loadTargets(); setInterval(loadTargets, 30000);
