'use strict';
const PALETTE = ['#ff5d5d','#4cc3ff','#ffd60a','#2fd27e','#c04cff','#ff9f0a','#64d2ff','#ff6ec7','#a3e635','#f0abfc'];
const state = { board: [], pits: [], st: null, selected: new Set(), seeded: false, laps: [], alerts: [] };
const $ = (id) => document.getElementById(id);
const colorOf = (num) => PALETTE[Math.abs(Number(num)) % PALETTE.length];
const fmt = (s, d = 3) => { if (s == null) return '–'; const m = Math.floor(s / 60); return `${m}:${(s - 60 * m).toFixed(d).padStart(d + 3, '0')}`; };
const esc = (t) => String(t ?? '').replace(/[&<>"']/g, (c) => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const SK = new URLSearchParams(location.search).get('session_key');   // e.g. http://localhost:8080/?session_key=99023
const withSK = (u) => (SK ? u + (u.includes('?') ? '&' : '?') + 'session_key=' + encodeURIComponent(SK) : u);
const getJSON = async (u) => { const r = await fetch(withSK(u)); if (!r.ok) throw new Error(u + ' ' + r.status); return r.json(); };

/* ---------- rendering ---------- */
function renderHeader() {
  const st = state.st || {};
  $('lap').textContent = `Lap ${st.current_lap ?? '–'} / ${st.total_laps ?? '–'}`;
  $('session').textContent = st.session_key ? `session ${st.session_key}${st.source ? ' · ' + st.source : ''}${st.mode ? ' · ' + st.mode : ''}` : '';
  const sc = $('sc'); const active = st.safety_car && st.safety_car.active;
  sc.classList.toggle('hidden', !active); sc.textContent = active ? '⚠ ' + st.safety_car.label : '';
}
function renderBoard() {
  const body = $('board');
  if (!state.board.length) { body.innerHTML = '<tr><td colspan="6" class="muted">Waiting for data…</td></tr>'; return; }
  body.innerHTML = state.board.map((r) => {
    const c = (r.tyre_compound || '?')[0];
    const gap = r.position === 1 ? 'Leader' : (r.gap_to_leader_s == null ? '–' : '+' + r.gap_to_leader_s.toFixed(1) + ' s');
    const sel = state.selected.has(r.driver_number) ? ' sel' : '';
    return `<tr class="row${sel}" data-d="${r.driver_number}" style="--c:${colorOf(r.driver_number)}">
      <td class="pos">${r.position ?? '–'}</td>
      <td class="drv"><b>${esc(r.name_acronym || '#' + r.driver_number)}</b><small>${esc(r.team_name || '')}</small></td>
      <td>${gap}</td><td class="${r.is_fastest_lap ? 'fl' : ''}">${fmt(r.lap_time_s, 1)}</td>
      <td><span class="tyre ${c}">${c}</span>${r.tyre_age != null ? `<span class="tyre-age">${r.tyre_age} laps</span>` : ''}</td>
      <td>${r.stops}</td></tr>`;
  }).join('');
}
function renderChips() {
  $('chips').innerHTML = state.board.map((r) =>
    `<button class="chip${state.selected.has(r.driver_number) ? ' on' : ''}" data-d="${r.driver_number}" style="--c:${colorOf(r.driver_number)}">${esc(r.name_acronym || r.driver_number)}</button>`).join('');
}
function renderPits() {
  const ul = $('pits');
  if (!state.pits.length) { ul.innerHTML = '<li class="muted">No pit stops yet.</li>'; return; }
  ul.innerHTML = state.pits.map((p) => {
    const name = esc(p.name_acronym || '#' + p.driver_number);
    const lane = p.pit_duration_s != null ? `${p.pit_duration_s.toFixed(1)} s` : 'n/a';
    if (p.positions_change == null) return `<li class="pitrow"><b>${name}</b>, lap ${p.lap_number} · Pit lane time: ${lane} · <span class="muted">effect pending (needs 3 laps after the stop)</span></li>`;
    const ch = p.positions_change; const cls = ch > 0 ? 'gain' : ch < 0 ? 'loss' : '';
    const sign = ch > 0 ? '+' + ch : ch < 0 ? '−' + Math.abs(ch) : '0';
    const avg = (p.avg_lap_before_s != null && p.avg_lap_after_s != null) ? ` · Avg lap: ${p.avg_lap_before_s.toFixed(1)} → ${p.avg_lap_after_s.toFixed(1)} s` : '';
    return `<li class="pitrow ${cls}"><b>${name}</b>, lap ${p.lap_number} · Pit lane time: ${lane} · P${p.position_before} → P${p.position_after} · <span class="${ch > 0 ? 'gain-t' : ch < 0 ? 'loss-t' : ''}">${sign}</span>${avg}</li>`;
  }).join('');
}
function renderAlerts() {
  const ul = $('alerts'); const items = [];
  const sc = state.st && state.st.safety_car;
  for (const a of state.alerts.slice(0, 15)) items.push(`<li class="alert ${esc(a.kind)}">${esc(a.text)}</li>`);
  items.push(`<li class="alert ${sc && sc.active ? 'pit_stop' : ''}">${esc(sc ? sc.label : 'Safety car: not active')}</li>`);
  ul.innerHTML = items.join('');
}

/* ---------- chart ---------- */
const pitMarkers = {
  id: 'pitMarkers',
  afterDatasetsDraw(chart) {
    const { ctx, chartArea, scales } = chart; if (!scales.x) return;
    chart.data.datasets.forEach((ds, i) => {
      if (!chart.isDatasetVisible(i)) return;
      (ds.pitLaps || []).forEach((lap) => {
        const idx = chart.data.labels.indexOf(lap); if (idx < 0) return;
        const x = scales.x.getPixelForValue(idx);
        ctx.save(); ctx.setLineDash([5, 4]); ctx.strokeStyle = ds.borderColor; ctx.lineWidth = 1.2; ctx.globalAlpha = .8;
        ctx.beginPath(); ctx.moveTo(x, chartArea.top); ctx.lineTo(x, chartArea.bottom); ctx.stroke(); ctx.restore();
      });
    });
  },
};
let chart;
function ensureChart() {
  if (chart || typeof Chart === 'undefined') return;
  Chart.defaults.color = '#8a93a6'; Chart.defaults.borderColor = '#262c3a';
  chart = new Chart($('lapchart'), {
    type: 'line', data: { labels: [], datasets: [] }, plugins: [pitMarkers],
    options: { responsive: true, maintainAspectRatio: false, animation: false, interaction: { mode: 'nearest', intersect: false },
      scales: { x: { title: { display: true, text: 'Lap' } }, y: { title: { display: true, text: 'Lap time (s)' }, ticks: { callback: (v) => fmt(v) } } },
      plugins: { legend: { display: false }, tooltip: { callbacks: { label: (c) => `${c.dataset.label}: ${fmt(c.parsed.y)}` } } } },
  });
}
async function refreshChart() {
  ensureChart(); if (!chart) return;
  const drivers = [...state.selected]; if (!drivers.length) { chart.data.labels = []; chart.data.datasets = []; chart.update(); return; }
  const rows = await getJSON('/api/laps?last=20&driver=' + drivers.join(','));
  const labels = [...new Set(rows.map((r) => r.lap_number))].sort((a, b) => a - b);
  chart.data.labels = labels;
  chart.data.datasets = drivers.map((d) => {
    const mine = rows.filter((r) => r.driver_number === d); const by = Object.fromEntries(mine.map((r) => [r.lap_number, r]));
    const color = colorOf(d);
    const times = labels.map((n) => (by[n] ? by[n].lap_time_s : null));
    // clip the y axis to normal racing laps so pit/safety-car laps do not flatten the chart
    return { label: (mine[0] && mine[0].name_acronym) || String(d), data: times, borderColor: color, backgroundColor: color, tension: .25, pointRadius: 2.5,
             spanGaps: true, pitLaps: mine.filter((r) => r.is_pit_lap).map((r) => r.lap_number) };
  });
  const all = chart.data.datasets.flatMap((d) => d.data).filter((v) => v != null).sort((a, b) => a - b);
  if (all.length) { const med = all[Math.floor(all.length / 2)]; chart.options.scales.y.min = Math.floor(med - 4); chart.options.scales.y.max = Math.ceil(med + 14); }
  chart.update();
}

/* ---------- data loading ---------- */
const TYRE_NAMES = { SOFT: 'S', MEDIUM: 'M', HARD: 'H', INTERMEDIATE: 'I', WET: 'W' };
async function refreshStrategy() {
  const data = await getJSON('/api/pit-analysis');
  const body = $('strategy');
  if (!data.by_compound.length) {
    body.innerHTML = '<tr><td colspan="6" class="muted">No completed pit-stop effects yet.</td></tr>';
    $('strategy-note').textContent = '';
    return;
  }
  const sg = (v, d = 2) => (v == null ? '–' : (v > 0 ? '+' : '') + v.toFixed(d));
  body.innerHTML = data.by_compound.map((r) => {
    const t = TYRE_NAMES[r.new_compound] || '?';
    const cls = r.avg_positions_change > 0 ? 'gain-t' : r.avg_positions_change < 0 ? 'loss-t' : '';
    return `<tr><td><span class="tyre ${t}">${t}</span> ${esc(r.new_compound)}</td><td>${r.stops}</td>`
      + `<td class="${cls}">${sg(r.avg_positions_change)}</td><td>${r.gained} / ${r.lost}</td>`
      + `<td>${r.avg_pit_duration_s == null ? '–' : r.avg_pit_duration_s.toFixed(1) + ' s'}</td><td>${sg(r.avg_lap_delta_s)} s</td></tr>`;
  }).join('');
  const best = data.by_driver[0], worst = data.by_driver[data.by_driver.length - 1];
  $('strategy-note').textContent = data.by_driver.length
    ? `Best net result: ${best.name_acronym || '#' + best.driver_number} (${sg(best.net_positions_change, 0)} places). `
      + `Worst: ${worst.name_acronym || '#' + worst.driver_number} (${sg(worst.net_positions_change, 0)} places). `
      + `Negative lap-time delta = faster on the new tyres.` : '';
}

function seedSelection() {
  if (state.seeded || !state.board.length) return;
  state.board.slice(0, 3).forEach((r) => state.selected.add(r.driver_number)); state.seeded = true;
}
function renderAll() { seedSelection(); renderHeader(); renderBoard(); renderChips(); renderPits(); renderAlerts(); }
function applySnapshot(s) {
  if (SK) { scheduleRefresh(); return; }     // a fixed session was requested: ignore the default-session snapshot
  state.st = s.state; state.board = s.leaderboard; state.pits = s.pit_stops; state.alerts = (s.state && s.state.alerts) || [];
  renderAll(); refreshChart().catch(console.error); refreshStrategy().catch(console.error);
}
let refreshTimer = null, refreshing = false, refreshAgain = false;
function scheduleRefresh() {
  // Throttle, not debounce: a refresh runs 350 ms after the FIRST event of a burst, so a busy burst
  // (4 workers => many events) can never push the screen update back and make a lap number disappear.
  if (refreshing) { refreshAgain = true; return; }
  if (refreshTimer) return;
  refreshTimer = setTimeout(runRefresh, 350);
}
async function runRefresh() {
  refreshTimer = null; refreshing = true;
  try {
    const [board, pits, st] = await Promise.all([getJSON('/api/leaderboard'), getJSON('/api/pit-stops'), getJSON('/api/state')]);
    state.board = board; state.pits = pits; state.st = st; state.alerts = st.alerts || [];
    renderAll(); await refreshChart(); await refreshStrategy();
  } catch (e) { console.error(e); }
  finally { refreshing = false; if (refreshAgain) { refreshAgain = false; scheduleRefresh(); } }
}

/* ---------- WebSocket with auto-reconnect ---------- */
let ws, backoff = 1000;
function setLive(on) { const el = $('live'); el.classList.toggle('off', !on); el.querySelector('b').textContent = on ? 'Live via WebSocket' : 'Reconnecting…'; }
function connect() {
  ws = new WebSocket(`${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}/ws`);
  ws.onopen = () => { setLive(true); backoff = 1000; };
  ws.onmessage = (m) => {
    const msg = JSON.parse(m.data);
    if (msg.type === 'snapshot') applySnapshot(msg);
    else if (msg.type === 'event') {
      // a live alert for a lap the replay has not reached yet is not shown now; the next refresh adds it at the right lap
      const reached = msg.lap == null || !state.st || msg.lap <= state.st.current_lap;
      if (msg.event === 'alert' && msg.text && reached) { state.alerts.unshift({ kind: msg.kind, text: msg.text, lap: msg.lap }); renderAlerts(); }
      scheduleRefresh();
    }
  };
  ws.onclose = () => { setLive(false); setTimeout(connect, backoff); backoff = Math.min(backoff * 2, 10000); };
  ws.onerror = () => ws.close();
}

document.addEventListener('click', (e) => {
  const el = e.target.closest('[data-d]'); if (!el) return;
  const d = Number(el.dataset.d);
  state.selected.has(d) ? state.selected.delete(d) : state.selected.add(d);
  renderBoard(); renderChips(); refreshChart().catch(console.error);
});

setLive(false);
getJSON('/api/state').then(() => scheduleRefresh()).catch(() => {});   // first paint even before the socket is up
connect();