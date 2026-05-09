'use strict';

// ============================================================================
// VentureAnalyst V4 — app.js
// ============================================================================

const API_BASE  = 'http://127.0.0.1:8000';
const TOKEN_KEY = 'ventureanalyst.jwt';
const USER_KEY  = 'ventureanalyst.user';

const AGENTS = {
  manager:     { name: 'Manager',     abbr: 'MGR',  hex: '#6366f1', model: 'deepseek-r1:8b' },
  researcher:  { name: 'Researcher',  abbr: 'RES',  hex: '#10b981', model: 'llama3.1'        },
  auditor:     { name: 'Auditor',     abbr: 'AUD',  hex: '#f59e0b', model: 'llama3.1'        },
  synthesizer: { name: 'Synthesizer', abbr: 'SYN',  hex: '#a78bfa', model: 'deepseek-r1:8b' },
  tools:       { name: 'Tools',       abbr: 'TOOL', hex: '#22d3ee', model: 'Tavily API'      },
};

const AGENT_SYSTEMS = {
  manager:     'Orchestrates the pipeline. Decides when research is sufficient and routes to the next phase.',
  researcher:  'Searches Tavily for market data, TAM, competitor intelligence, and founder signals.',
  auditor:     'Audits GitHub presence, technical stack, IP, OSS traction, and compliance posture.',
  synthesizer: 'Produces the final investment-grade report from all collected findings.',
  tools:       'Executes Tavily web searches on behalf of researcher and auditor agents.',
};

const SUGGESTIONS = [
  'Anthropic enterprise AI provider',
  'AI infrastructure TAM 2024',
  'Stripe competitive moat',
  'Mistral AI technical audit',
];

// ── Application state ─────────────────────────────────────────────────────────
const state = {
  token:                localStorage.getItem(TOKEN_KEY),
  user:                 readStoredUser(),
  eventCount:           0,
  running:              false,
  markdownBuffer:       '',
  activeStreamController: null,
  statsTimer:           null,
  currentJobId:         null,
  lastStreamSeq:        0,
  notifications:        [],
  unreadCount:          0,
  agentStats:           Object.fromEntries(Object.keys(AGENTS).map(k => [k, { runs: 0, lastActive: null, latency: null }])),
  chatHistory:          [],
  chatJobId:            null,
  chatStreamController: null,
  currentView:          'analyze',
  scoreBreakdown:       null,
};

// ── DOM helpers ───────────────────────────────────────────────────────────────
// $ = getElementById (single element by id)
// $$ = querySelectorAll (multiple elements by CSS selector)
const $  = id  => document.getElementById(id);
const $$ = sel => Array.from(document.querySelectorAll(sel));

function readStoredUser() {
  try { return JSON.parse(localStorage.getItem(USER_KEY) || 'null'); } catch { return null; }
}

function escapeHtml(v) {
  return String(v ?? '')
    .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;').replace(/'/g, '&#039;');
}

function hexRgb(hex) {
  const n = parseInt(hex.replace('#', ''), 16);
  return `${(n >> 16) & 255},${(n >> 8) & 255},${n & 255}`;
}

function clampPercent(v) {
  const n = Number(v);
  return Number.isFinite(n) ? Math.max(0, Math.min(100, n)) : 0;
}

function time12() {
  return new Date().toLocaleTimeString('en-US', { hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit' });
}

function initials(s) {
  const v = String(s || '').trim();
  if (!v) return '--';
  return v.replace(/@.*/, '').split(/[\s._-]+/).filter(Boolean).slice(0, 2).map(p => p[0].toUpperCase()).join('');
}

function authHeaders(extra = {}) {
  return { ...extra, Authorization: `Bearer ${state.token}` };
}

// ── API fetch wrapper ─────────────────────────────────────────────────────────
async function apiFetch(path, options = {}) {
  const headers = options.headers || {};
  const res = await fetch(`${API_BASE}${path}`, {
    ...options,
    headers: state.token ? authHeaders(headers) : headers,
  });
  if (res.status === 401) { clearSession(); showAuthOverlay(); throw new Error('Session expired.'); }
  if (!res.ok) {
    let msg = `Request failed with ${res.status}`;
    try { const p = await res.json(); msg = p.detail || p.message || msg; } catch { try { msg = await res.text(); } catch {} }
    throw new Error(msg);
  }
  return res;
}

// ── Session management ────────────────────────────────────────────────────────
function storeSession(payload) {
  state.token = payload.access_token;
  state.user  = { username: payload.username, user_id: payload.user_id };
  localStorage.setItem(TOKEN_KEY, state.token);
  localStorage.setItem(USER_KEY, JSON.stringify(state.user));
  updateProfile();
}

function clearSession() {
  state.token = null;
  state.user  = null;
  localStorage.removeItem(TOKEN_KEY);
  localStorage.removeItem(USER_KEY);
  if (state.activeStreamController) { state.activeStreamController.abort(); state.activeStreamController = null; }
  if (state.chatStreamController)   { state.chatStreamController.abort();   state.chatStreamController   = null; }
}

function showAuthOverlay() { $('auth-overlay')?.classList.add('visible'); }
function hideAuthOverlay() { $('auth-overlay')?.classList.remove('visible'); }

function setAuthMode(mode) {
  $$('[data-auth-tab]').forEach(t => t.classList.toggle('active', t.dataset.authTab === mode));
  $('login-form')?.classList.toggle('active', mode === 'login');
  $('register-form')?.classList.toggle('active', mode === 'register');
  if ($('login-error'))    $('login-error').textContent    = '';
  if ($('register-error')) $('register-error').textContent = '';
}

async function handleLogin(e) {
  e.preventDefault();
  const err = $('login-error');
  if (err) err.textContent = '';
  try {
    const res = await fetch(`${API_BASE}/login`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ email: $('login-email').value.trim(), password: $('login-password').value }),
    });
    if (!res.ok) { const p = await res.json().catch(() => ({})); throw new Error(p.detail || 'Unable to log in.'); }
    storeSession(await res.json());
    hideAuthOverlay();
    await bootAuthenticatedUI();
  } catch (ex) { if (err) err.textContent = ex.message || 'Unable to log in.'; }
}

async function handleRegister(e) {
  e.preventDefault();
  const err = $('register-error');
  if (err) err.textContent = '';
  try {
    const res = await fetch(`${API_BASE}/register`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({
        username: $('register-username').value.trim(),
        email:    $('register-email').value.trim(),
        password: $('register-password').value,
      }),
    });
    if (!res.ok) { const p = await res.json().catch(() => ({})); throw new Error(p.detail || 'Unable to create account.'); }
    storeSession(await res.json());
    hideAuthOverlay();
    await bootAuthenticatedUI();
  } catch (ex) { if (err) err.textContent = ex.message || 'Unable to create account.'; }
}

async function refreshCurrentUser() {
  if (!state.token) return;
  try {
    const res  = await apiFetch('/me');
    const user = await res.json();
    state.user = { username: user.username, email: user.email, user_id: user.id };
    localStorage.setItem(USER_KEY, JSON.stringify(state.user));
    updateProfile();
  } catch (ex) { console.warn('Unable to refresh profile:', ex); }
}

function updateProfile() {
  const label = state.user?.username || state.user?.email || 'User';
  if ($('profile-button')) $('profile-button').textContent = initials(label);
  if ($('profile-name'))   $('profile-name').textContent   = label;
}

function logout() { clearSession(); window.location.reload(); }

// ── Sidebar: agent status list ────────────────────────────────────────────────
function buildSidebar() {
  const wrap = $('agent-list');
  if (!wrap) return;
  wrap.innerHTML = '';
  Object.entries(AGENTS).forEach(([key, cfg]) => {
    const el  = document.createElement('div');
    el.className = 'agent-row';
    el.innerHTML = `
      <div class="agent-left">
        <div class="agent-dot idle" id="dot-${key}" style="background:${cfg.hex};opacity:.28"></div>
        <div class="agent-name">${cfg.name}</div>
      </div>
      <div class="agent-badge ${key === 'manager' ? 'badge-ready' : 'badge-idle'}" id="badge-${key}">
        ${key === 'manager' ? 'Ready' : 'Idle'}
      </div>`;
    wrap.appendChild(el);
  });
}

function buildSuggestions() {
  const wrap = $('suggestions');
  if (!wrap || wrap.childElementCount) return;
  SUGGESTIONS.forEach(s => {
    const chip = document.createElement('div');
    chip.className = 'chip';
    chip.textContent = s;
    chip.addEventListener('click', () => {
      const inp = $('analysis-input');
      if (inp) { inp.value = s; inp.focus(); }
    });
    wrap.appendChild(chip);
  });
}

function setAgent(key, agentState) {
  if (!key || !AGENTS[key]) return;
  const dot   = $(`dot-${key}`);
  const badge = $(`badge-${key}`);
  if (!dot || !badge) return;
  const cfg = AGENTS[key];
  const rgb = hexRgb(cfg.hex);

  if (agentState === 'active') {
    dot.className       = 'agent-dot active';
    dot.style.cssText   = `background:${cfg.hex}`;
    badge.textContent   = 'Active';
    badge.className     = 'agent-badge';
    badge.style.cssText = `background:rgba(${rgb},.14);color:${cfg.hex};border:1px solid rgba(${rgb},.22)`;
    state.agentStats[key] = { ...state.agentStats[key], lastActive: new Date().toISOString(), runs: (state.agentStats[key].runs || 0) + 1 };
    return;
  }
  if (agentState === 'done') {
    dot.className       = 'agent-dot done';
    dot.style.cssText   = `background:${cfg.hex};opacity:0.5`;
    badge.textContent   = 'Done';
    badge.className     = 'agent-badge badge-ready';
    badge.style.cssText = '';
    return;
  }
  dot.className       = 'agent-dot idle';
  dot.style.cssText   = `background:${cfg.hex}`;
  badge.textContent   = agentState === 'ready' ? 'Ready' : 'Idle';
  badge.className     = `agent-badge ${agentState === 'ready' ? 'badge-ready' : 'badge-idle'}`;
  badge.style.cssText = '';
}

function resetAgents() {
  Object.keys(AGENTS).forEach(k => setAgent(k, k === 'manager' ? 'ready' : 'idle'));
}

// ── Activity feed ─────────────────────────────────────────────────────────────
function addEvent({ type, agent, text, detail, duration }) {
  const feed = $('event-feed');
  if (!feed) return;
  if (state.eventCount === 0) feed.innerHTML = '';
  state.eventCount++;
  const ec = $('event-count');
  if (ec) ec.textContent = `${state.eventCount} event${state.eventCount === 1 ? '' : 's'}`;

  const cfg    = agent ? AGENTS[agent] : null;
  const rgb    = cfg ? hexRgb(cfg.hex) : '255,255,255';
  const isLive = type === 'node_start' || type === 'tool_start';
  const el     = document.createElement('div');
  el.className  = 'event-item';
  el.innerHTML  = `
    <div class="ev-timeline">
      <div class="ev-dot${isLive ? ' pulsing' : ''}" style="background:${cfg ? cfg.hex : 'var(--border-emphasis)'}"></div>
      <div class="ev-line"></div>
    </div>
    <div class="ev-body">
      <div class="ev-head">
        ${cfg ? `<div class="ev-tag" style="background:rgba(${rgb},.1);color:${cfg.hex}">${cfg.abbr}</div>` : ''}
        <div class="ev-type">${escapeHtml(type.replace(/_/g, ' '))}</div>
        ${duration ? `<div class="ev-duration">${escapeHtml(duration)}</div>` : ''}
        <div class="ev-time">${time12()}</div>
      </div>
      <div class="ev-text">${escapeHtml(text || '')}</div>
      ${detail ? `<div class="ev-detail">${escapeHtml(detail)}</div>` : ''}
    </div>`;
  feed.appendChild(el);
  if (feed.parentElement) feed.parentElement.scrollTop = feed.parentElement.scrollHeight;
}

function addPhase(text, pct) {
  const feed = $('event-feed');
  if (!feed) return;
  if (state.eventCount === 0) feed.innerHTML = '';
  const el = document.createElement('div');
  el.className = 'phase-banner';
  el.innerHTML = `
    <div class="phase-glyph">*</div>
    <div class="phase-text">${escapeHtml(text)}</div>
    <div class="phase-track"><div class="phase-fill" style="--w:${clampPercent(pct)}%"></div></div>`;
  feed.appendChild(el);
  if (feed.parentElement) feed.parentElement.scrollTop = feed.parentElement.scrollHeight;
}

// ── Report panel ──────────────────────────────────────────────────────────────
function showShimmer() {
  const rc = $('report-content');
  if (!rc) return;
  rc.innerHTML = [90, 72, 84, 60, 78, 50]
    .map(w => `<div class="shimmer" style="width:${w}%"></div>`).join('');
}

function renderMarkdown(target, md) {
  if (!target) return;
  if (window.marked) {
    target.innerHTML = marked.parse(md || '');
  } else {
    target.innerHTML = `<pre style="white-space:pre-wrap;font-family:var(--font-sans)">${escapeHtml(md || '')}</pre>`;
  }
}

function setScore(id, barId, value, color) {
  const score = clampPercent(value);
  const el    = $(id);
  const bar   = $(barId);
  if (!el || !bar) return;
  el.textContent       = Math.round(score);
  el.style.color       = color;
  bar.style.background = color;
  requestAnimationFrame(() => requestAnimationFrame(() => { bar.style.width = `${score}%`; }));
}

function showScoreGrid(overallScore, breakdown) {
  const overall = clampPercent(overallScore || 0);
  const tc = $('toc-card');
  const sg = $('score-grid');
  if (tc) tc.style.display = 'block';
  if (sg) sg.style.display = 'grid';
  setScore('score-overall', 'bar-overall', overall, '#6366f1');
  if (breakdown) {
    setScore('score-market', 'bar-market', (breakdown.market_score / 5) * 100,    '#10b981');
    setScore('score-tech',   'bar-tech',   (breakdown.technical_score / 5) * 100, '#f59e0b');
    setScore('score-conf',   'bar-conf',   (breakdown.moat_score / 4) * 100,      '#a78bfa');
  } else {
    setScore('score-market', 'bar-market', Math.min(100, overall + 4), '#10b981');
    setScore('score-tech',   'bar-tech',   Math.max(0, overall - 3),   '#f59e0b');
    setScore('score-conf',   'bar-conf',   Math.min(100, overall + 2), '#a78bfa');
  }
}

function mapNodeToAgent(nodeName) {
  const map = { manager: 'manager', market_researcher: 'researcher', technical_auditor: 'auditor', synthesizer: 'synthesizer', web_search: 'tools' };
  return map[nodeName] || null;
}

function eventText(payload) {
  return payload.content || payload.data || payload.input || payload.output || payload.message || '';
}

// ── Reset analysis ────────────────────────────────────────────────────────────
function resetAnalysis(clearInput = true) {
  if (state.activeStreamController) { state.activeStreamController.abort(); state.activeStreamController = null; }
  state.running        = false;
  state.eventCount     = 0;
  state.markdownBuffer = '';
  state.currentJobId   = null;
  state.lastStreamSeq  = 0;
  state.scoreBreakdown = null;
  hideHitlPanel();

  const inp = $('analysis-input');
  if (clearInput && inp) inp.value = '';

  const ef = $('event-feed');
  if (ef) ef.innerHTML = `
    <div class="empty-state">
      <div class="empty-icon">+</div>
      <div class="empty-text">Enter a query above to begin orchestration</div>
    </div>`;

  const ec = $('event-count');
  if (ec) ec.textContent = '0 events';

  const rc = $('report-content');
  if (rc) rc.innerHTML = `
    <div class="empty-state">
      <div class="empty-icon" style="font-size:24px">DOC</div>
      <div class="empty-text">Report will appear here</div>
    </div>`;

  const tc = $('toc-card');
  const sg = $('score-grid');
  if (tc) tc.style.display = 'none';
  if (sg) sg.style.display = 'none';

  ['bar-overall', 'bar-market', 'bar-tech', 'bar-conf'].forEach(id => {
    const el = $(id);
    if (el) el.style.width = '0';
  });
  resetAgents();
}

// ── Start analysis ────────────────────────────────────────────────────────────
async function startAnalysis() {
  if (!state.token) { showAuthOverlay(); return; }
  const inp   = $('analysis-input');
  const query = inp ? inp.value.trim() : '';
  if (!query || state.running) return;

  state.running = true;
  resetAnalysis(false);
  state.running = true;
  showShimmer();
  addPhase('Initializing orchestration pipeline...', 10);
  addEvent({ type: 'system', text: `Submitting query: "${query}"` });

  try {
    const res     = await apiFetch('/analyze', {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ query }),
    });
    const payload = await res.json();
    addEvent({ type: 'system', text: `Job created: ${payload.job_id.slice(0, 8)}`, detail: 'Opening live stream...' });
    loadHistory();
    state.currentJobId  = payload.job_id;
    state.lastStreamSeq = 0;
    connectStream(payload.job_id);
  } catch (ex) {
    addEvent({ type: 'error', text: ex.message || 'Failed to start analysis.' });
    const rc = $('report-content');
    if (rc) rc.innerHTML = `<div class="empty-text">${escapeHtml(ex.message || 'Failed.')}</div>`;
    state.running = false;
  }
}

// ── SSE consumer ──────────────────────────────────────────────────────────────
async function connectStream(jobId) {
  if (state.activeStreamController) state.activeStreamController.abort();

  const controller = new AbortController();
  state.activeStreamController = controller;
  state.currentJobId = jobId;

  try {
    console.log(`[SSE] Opening stream for job ${jobId}`);
    addEvent({ type: 'stream', text: 'Connecting to live stream...' });

    const res = await fetch(`${API_BASE}/analyze/${jobId}/stream`, {
      method:  'GET',
      headers: authHeaders({ Accept: 'text/event-stream' }),
      signal:  controller.signal,
    });

    console.log(`[SSE] HTTP ${res.status} ok=${res.ok}`);

    if (res.status === 401) { clearSession(); showAuthOverlay(); throw new Error('Session expired.'); }
    if (!res.ok || !res.body) throw new Error(`Stream failed with ${res.status}`);

    const reader  = res.body.getReader();
    const decoder = new TextDecoder('utf-8');
    let buffer      = '';
    let totalChunks = 0;
    let totalBytes  = 0;

    // Frame dispatcher — ignores SSE comment lines (: ...) used for padding/heartbeat
    const dispatchFrame = frame => {
      if (frame.trimStart().startsWith(':')) {
        console.log('[SSE] Comment/padding frame ignored, length:', frame.length);
        return;
      }
      const dataLines = frame.split(/\r?\n/)
        .filter(l => l.startsWith('data:'))
        .map(l => l.slice(5).trimStart());
      if (!dataLines.length) return;
      const raw = dataLines.join('\n').trim();
      if (!raw) return;
      try {
        handleStreamPayload(JSON.parse(raw));
      } catch (err) {
        console.warn('[SSE] JSON parse error:', raw.slice(0, 300), err);
        addEvent({ type: 'warning', text: 'Unreadable stream event.', detail: raw.slice(0, 300) });
      }
    };

    while (true) {
      const { value, done } = await reader.read();

      // ── SSE DIAGNOSTIC: log every chunk that crosses the network boundary ───
      // If this never fires when Ollama is ON, the server is not flushing.
      // If it fires but events don't render, the parser is the problem.
      console.log('[SSE] RAW BYTES ARRIVED:', value ? value.length : 0, 'done:', done);

      if (done) {
        const tail = decoder.decode();
        if (tail) buffer += tail;
        console.log(`[SSE] Stream closed. ${totalChunks} chunks, ${totalBytes} bytes.`);
        break;
      }

      totalChunks++;
      totalBytes += value.length;
      console.log(`[SSE] Chunk #${totalChunks} — ${value.length}B (${totalBytes}B total)`);
      buffer += decoder.decode(value, { stream: true });

      let boundary;
      while ((boundary = buffer.indexOf('\n\n')) !== -1) {
        const frame = buffer.slice(0, boundary);
        buffer = buffer.slice(boundary + 2);
        if (frame.trim()) dispatchFrame(frame);
      }
    }

    if (buffer.trim()) dispatchFrame(buffer);

  } catch (ex) {
    if (ex.name === 'AbortError') { console.log('[SSE] Aborted (expected).'); return; }
    console.error('[SSE] Error:', ex);
    addEvent({ type: 'error', text: ex.message || 'Stream disconnected.' });
    state.running = false;
  } finally {
    if (state.activeStreamController === controller) state.activeStreamController = null;
  }
}

// ── Stream payload handler ────────────────────────────────────────────────────
function handleStreamPayload(payload) {
  if (Number.isFinite(payload.seq)) {
    if (payload.seq <= state.lastStreamSeq) return;
    state.lastStreamSeq = payload.seq;
  }

  const agentKey = mapNodeToAgent(payload.node);
  const text     = eventText(payload);

  // ── Throttled notification poll — NOT on every event ───────────────────
  // Only poll after terminal events (done/error/paused) or at most once
  // per 8-second window; fetchNotifications() enforces this itself.
  if (['done', 'error', 'paused', 'node_end'].includes(payload.type)) {
    fetchNotifications();
  }

  switch (payload.type) {

    case 'connected':
      console.log('[SSE] Handshake received:', payload.message);
      addEvent({ type: 'system', text: payload.message || 'Stream established.' });
      break;

    case 'phase_change':
      addPhase(text || 'Phase changed', 35);
      addEvent({ type: 'phase_change', text: text || 'Phase changed' });
      break;

    case 'node_start':
      setAgent(agentKey, 'active');
      addEvent({ type: 'node_start', agent: agentKey, text: payload.node || 'Agent started', detail: text });
      break;

    case 'node_end':
      setAgent(agentKey, 'done');
      addEvent({ type: 'node_end', agent: agentKey, text: payload.node || 'Agent completed', detail: text });
      break;

    case 'tool_start':
      setAgent('tools', 'active');
      addEvent({ type: 'tool_start', agent: 'tools', text: payload.tool || 'Tool started', detail: text });
      break;

    case 'tool_result':
      setAgent('tools', 'idle');
      addEvent({ type: 'tool_result', agent: 'tools', text: payload.tool || 'Tool completed', detail: text });
      break;

    case 'token': {
      const tc = $('toc-card');
      const sg = $('score-grid');
      if (tc && tc.style.display === 'none') {
        if (tc) tc.style.display = 'block';
        if (sg) sg.style.display = 'grid';
      }
      state.markdownBuffer += payload.content || '';
      const rc = $('report-content');
      if (rc) renderMarkdown(rc, state.markdownBuffer);
      const rb = $('report-body');
      if (rb) rb.scrollTop = rb.scrollHeight;
      break;
    }

    case 'done': {
      addPhase('Analysis complete', 100);
      state.scoreBreakdown = payload.score_breakdown || null;
      showScoreGrid(payload.score || 0, state.scoreBreakdown);
      state.running      = false;
      state.currentJobId = null;
      hideHitlPanel();
      if (state.activeStreamController) state.activeStreamController.abort();
      loadHistory();
      const vr = $('view-reports');
      if (vr && vr.classList.contains('active-view')) loadReports();
      if (state.currentView === 'agents') renderAgentsDashboard();
      break;
    }

    case 'paused':
      addPhase('Human review checkpoint', 72);
      addEvent({ type: 'paused', text: text || 'Awaiting human guidance before final synthesis.' });
      state.running = false;
      showHitlPanel(payload.job_id || state.currentJobId);
      break;

    case 'resume':
      addPhase('Resuming final synthesis', 78);
      addEvent({ type: 'resume', text: text || 'Human guidance received. Resuming synthesis.' });
      state.running = true;
      hideHitlPanel();
      showShimmer();
      break;

    case 'error':
      addEvent({ type: 'error', text: payload.message || text || 'Analysis failed.' });
      state.running = false;
      hideHitlPanel();
      if (state.activeStreamController) state.activeStreamController.abort();
      break;

    default:
      addEvent({ type: payload.type || 'event', agent: agentKey, text: text || 'Event received' });
  }

}

// ── HITL panel ────────────────────────────────────────────────────────────────
function showHitlPanel(jobId) {
  state.currentJobId = jobId || state.currentJobId;
  const panel = $('hitl-panel');
  const input = $('hitl-input');
  if (!panel || !input) return;
  panel.classList.add('visible');
  panel.setAttribute('aria-hidden', 'false');
  input.value = '';
  input.focus();
}

function hideHitlPanel() {
  const panel = $('hitl-panel');
  if (!panel) return;
  panel.classList.remove('visible');
  panel.setAttribute('aria-hidden', 'true');
}

async function resumeAnalysis() {
  const jobId     = state.currentJobId;
  const input     = $('hitl-input');
  const submitBtn = $('hitl-submit');
  const feedback  = input ? input.value.trim() : '';
  if (!jobId) return;

  state.running = true;
  if (submitBtn) { submitBtn.disabled = true; submitBtn.textContent = 'Sending…'; }

  addEvent({ type: 'human_feedback', text: feedback ? 'Sending reviewer guidance...' : 'Continuing...', detail: feedback });
  if (input) input.value = '';
  hideHitlPanel();
  showShimmer();

  try {
    const res = await apiFetch(`/analyze/${jobId}/resume`, {
      method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ feedback }),
    });
    await res.json();
    connectStream(jobId);
  } catch (ex) {
    addEvent({ type: 'error', text: ex.message || 'Unable to resume.' });
    state.running = false;
    if (submitBtn) { submitBtn.disabled = false; submitBtn.textContent = 'Send'; }
  }
}

function continueAnalysis() {
  const inp = $('hitl-input');
  if (inp) inp.value = '';
  resumeAnalysis();
}

// ── Delete analysis ───────────────────────────────────────────────────────────
async function deleteJob(jobId, historyEl) {
  if (historyEl) {
    historyEl.style.transition    = 'opacity 0.2s, max-height 0.3s, margin 0.3s, padding 0.3s';
    historyEl.style.opacity       = '0';
    historyEl.style.maxHeight     = historyEl.offsetHeight + 'px';
    requestAnimationFrame(() => {
      historyEl.style.maxHeight      = '0';
      historyEl.style.marginBottom   = '0';
      historyEl.style.paddingTop     = '0';
      historyEl.style.paddingBottom  = '0';
    });
    setTimeout(() => historyEl.remove(), 350);
  }

  if (state.currentJobId === jobId) {
    if (state.activeStreamController) state.activeStreamController.abort();
    resetAnalysis(false);
  }

  try {
    await apiFetch(`/analyze/${jobId}`, { method: 'DELETE' });
    const reportCard = document.querySelector(`[data-job-id="${jobId}"]`);
    if (reportCard) {
      reportCard.style.transition = 'opacity 0.2s';
      reportCard.style.opacity    = '0';
      setTimeout(() => reportCard.remove(), 250);
    }
  } catch (ex) {
    if (historyEl) {
      historyEl.style.opacity       = '1';
      historyEl.style.maxHeight     = '';
      historyEl.style.marginBottom  = '';
      historyEl.style.paddingTop    = '';
      historyEl.style.paddingBottom = '';
    }
    addEvent({ type: 'error', text: `Delete failed: ${ex.message}` });
    loadHistory();
  }
}

// ── History sidebar ───────────────────────────────────────────────────────────
async function loadHistory() {
  const wrap = $('history-list');
  if (!wrap || !state.token) return;

  try {
    const res  = await apiFetch('/jobs');
    const jobs = await res.json();
    wrap.innerHTML = '';

    if (!jobs.length) {
      wrap.innerHTML = '<div class="empty-text" style="padding:8px;color:var(--text-quaternary)">No analyses yet.</div>';
      return;
    }

    jobs.slice(0, 10).forEach(job => {
      const el         = document.createElement('div');
      el.className     = 'history-item';
      el.dataset.jobId = job.id;

      const done   = job.status === 'done';
      const failed = job.status === 'error';
      const icon   = done ? 'OK' : failed ? 'ERR' : 'RUN';
      const color  = done ? 'rgba(16,185,129,0.12)' : failed ? 'rgba(239,68,68,0.12)' : 'rgba(99,102,241,0.14)';

      el.innerHTML = `
        <div class="h-icon" style="background:${color}">${icon}</div>
        <div class="h-text">
          <div class="h-title">${escapeHtml(job.query)}</div>
          <div class="h-meta">${escapeHtml(job.status)} · ${escapeHtml(job.id.slice(0, 6))}</div>
        </div>
        <button class="h-delete" title="Delete" data-job-id="${escapeHtml(job.id)}" aria-label="Delete analysis">
          <svg viewBox="0 0 16 16" width="12" height="12" fill="none" stroke="currentColor" stroke-width="1.5">
            <path d="M2 4h12M5 4V2.5h6V4M6 7v5M10 7v5M3.5 4l.8 9h7.4l.8-9"/>
          </svg>
        </button>`;

      el.querySelector('.h-text').addEventListener('click', () => loadPastJob(job.id));
      el.querySelector('.h-icon').addEventListener('click', () => loadPastJob(job.id));
      el.querySelector('.h-delete').addEventListener('click', async ev => {
        ev.stopPropagation();
        deleteJob(job.id, el);
      });

      wrap.appendChild(el);
    });
  } catch (ex) {
    wrap.innerHTML = `<div class="empty-text" style="padding:8px;color:#fca5a5">${escapeHtml(ex.message)}</div>`;
  }
}

async function loadPastJob(jobId) {
  switchView('analyze');
  resetAnalysis(false);
  const rc = $('report-content');
  if (rc) rc.innerHTML = '<div class="empty-text">Loading report...</div>';

  try {
    const res = await apiFetch(`/jobs/${jobId}`);
    const job = await res.json();

    state.scoreBreakdown = job.score_breakdown || null;
    showScoreGrid(job.overall_score || 0, state.scoreBreakdown);

    if (job.report_markdown) {
      state.markdownBuffer = job.report_markdown;
      if (rc) renderMarkdown(rc, job.report_markdown);
    } else {
      if (rc) rc.innerHTML = `<div class="empty-text">Job is ${escapeHtml(job.status)} — no report yet.</div>`;
    }

    state.chatJobId = jobId;
    addEvent({ type: 'system', text: `Loaded: ${job.id.slice(0, 8)}`, detail: job.query });
  } catch (ex) {
    if (rc) rc.innerHTML = `<div class="empty-text">${escapeHtml(ex.message)}</div>`;
  }
}

// ── Reports view ──────────────────────────────────────────────────────────────
async function loadReports() {
  const grid = $('reports-grid');
  if (!grid || !state.token) return;
  grid.innerHTML = '<div class="empty-text">Loading reports...</div>';

  try {
    const res  = await apiFetch('/jobs');
    const jobs = await res.json();

    if (!jobs.length) {
      grid.innerHTML = '<div class="empty-text">No reports yet. Run an analysis to create one.</div>';
      return;
    }

    grid.innerHTML = '';
    jobs.forEach(job => {
      const card     = document.createElement('div');
      card.className = 'job-card';
      card.dataset.jobId = job.id;
      const created  = job.created_at ? new Date(job.created_at).toLocaleString() : 'Unknown';
      card.innerHTML = `
        <div class="job-card-title">${escapeHtml(job.query)}</div>
        <div class="job-card-meta">
          <span class="status-badge ${escapeHtml(job.status)}">${escapeHtml(job.status)}</span>
          <span>${escapeHtml(String(job.overall_score ?? '--'))}/100</span>
        </div>
        <div class="job-card-meta" style="margin-top:10px">
          <span>${escapeHtml(created)}</span>
          <span>${escapeHtml(job.id.slice(0, 8))}</span>
        </div>`;
      card.addEventListener('click', () => loadPastJob(job.id));
      grid.appendChild(card);
    });
  } catch (ex) {
    grid.innerHTML = `<div class="empty-text" style="color:#fca5a5">${escapeHtml(ex.message)}</div>`;
  }
}

// ── Notification system ───────────────────────────────────────────────────────
// Throttled: at most one in-flight notifications fetch at a time,
// and never more than once every 8 seconds from the stream loop.
let _notifFetchPending = false;
let _notifLastFetch    = 0;

async function fetchNotifications(force = false) {
  if (!state.token) return;
  const now = Date.now();
  // Prevent the stream-event storm from hammering /notifications
  if (!force && (_notifFetchPending || now - _notifLastFetch < 8000)) return;
  _notifFetchPending = true;
  try {
    const res  = await apiFetch('/notifications');
    const data = await res.json();
    state.notifications = data.notifications || [];
    state.unreadCount   = data.unread || 0;
    _notifLastFetch     = Date.now();
    renderNotificationBadge();
  } catch { /* non-fatal */ } finally {
    _notifFetchPending = false;
  }
}

function renderNotificationBadge() {
  const btn = $('notif-btn');
  if (!btn) return;
  let badge = btn.querySelector('.notif-badge');
  if (state.unreadCount > 0) {
    if (!badge) {
      badge = document.createElement('span');
      badge.className = 'notif-badge';
      btn.appendChild(badge);
    }
    badge.textContent = state.unreadCount > 9 ? '9+' : state.unreadCount;
  } else {
    if (badge) badge.remove();
  }
}

function toggleNotificationPanel() {
  let panel = $('notif-panel');
  if (!panel) {
    panel = buildNotificationPanel();
    document.body.appendChild(panel);
  } else {
    panel.classList.toggle('visible');
    if (panel.classList.contains('visible')) renderNotificationList(panel);
  }
}

function buildNotificationPanel() {
  const panel     = document.createElement('div');
  panel.id        = 'notif-panel';
  panel.className = 'notif-panel visible';
  renderNotificationList(panel);
  setTimeout(() => {
    document.addEventListener('click', function handler(e) {
      const nb = $('notif-btn');
      if (!panel.contains(e.target) && e.target.id !== 'notif-btn' && !(nb && nb.contains(e.target))) {
        panel.classList.remove('visible');
        document.removeEventListener('click', handler);
      }
    });
  }, 0);
  return panel;
}

function renderNotificationList(panel) {
  const ICONS  = { done: '✅', error: '❌', hitl: '👤', stream: '📡', warning: '⚠️' };
  const notifs = state.notifications;

  panel.innerHTML = `
    <div class="notif-header">
      <span>Notifications</span>
      ${notifs.length ? '<button id="notif-clear" style="font-size:10px;color:var(--text-quaternary);cursor:pointer">Mark all read</button>' : ''}
    </div>
    ${notifs.length === 0
      ? '<div class="notif-empty">No notifications yet.</div>'
      : notifs.slice(0, 15).map(n => `
          <div class="notif-item${n.read ? '' : ' notif-unread'}">
            <div class="notif-icon">${ICONS[n.type] || '📋'}</div>
            <div class="notif-body">
              <div class="notif-title">${escapeHtml(n.title || n.type)}</div>
              <div class="notif-text">${escapeHtml(n.body || '')}</div>
              <div class="notif-ts">${new Date(n.ts).toLocaleTimeString()}</div>
            </div>
          </div>`).join('')
    }`;

  const clearBtn = panel.querySelector('#notif-clear');
  if (clearBtn) {
    clearBtn.addEventListener('click', async () => {
      try {
        await apiFetch('/notifications/read-all', { method: 'POST' });
        state.unreadCount = 0;
        state.notifications.forEach(n => { n.read = true; });
        renderNotificationBadge();
        renderNotificationList(panel);
      } catch { /* non-fatal */ }
    });
  }
}

// ── Agents dashboard ──────────────────────────────────────────────────────────
function renderAgentsDashboard() {
  const section = $('view-agents');
  if (!section) return;

  section.innerHTML = `
    <div class="view-heading">Agent Control Dashboard</div>
    <p class="view-copy">Live observability across all AI agents. Stats update as analyses run.</p>
    <div class="agents-grid">
      ${Object.entries(AGENTS).map(([key, cfg]) => {
        const stats = state.agentStats[key] || {};
        const rgb   = hexRgb(cfg.hex);
        return `
          <div class="agent-card" style="border-color:rgba(${rgb},.2)">
            <div class="agent-card-header" style="background:rgba(${rgb},.08)">
              <div class="agent-card-dot" style="background:${cfg.hex}"></div>
              <div class="agent-card-name">${cfg.name}</div>
              <div class="agent-card-badge" id="card-badge-${key}" style="color:${cfg.hex}">${key === 'manager' ? 'Ready' : 'Idle'}</div>
            </div>
            <div class="agent-card-body">
              <div class="agent-card-row"><span>Model</span><code>${cfg.model}</code></div>
              <div class="agent-card-row"><span>Executions</span><span>${stats.runs || 0}</span></div>
              <div class="agent-card-row"><span>Last Active</span><span>${stats.lastActive ? new Date(stats.lastActive).toLocaleTimeString() : '—'}</span></div>
              <div class="agent-card-row"><span>Tools</span><span>${key === 'researcher' || key === 'auditor' ? 'web_search' : key === 'tools' ? 'Tavily API' : '—'}</span></div>
            </div>
            <div class="agent-card-prompt">
              <div class="agent-card-prompt-label">System Role</div>
              <div class="agent-card-prompt-text">${escapeHtml(AGENT_SYSTEMS[key])}</div>
            </div>
          </div>`;
      }).join('')}
    </div>`;
}

// ── Chats view ────────────────────────────────────────────────────────────────
function renderChatsView() {
  const section = $('view-chats');
  if (!section) return;

  const hasReport = !!state.chatJobId;

  section.innerHTML = `
    <div class="view-heading">Research Assistant</div>
    <p class="view-copy">${hasReport
      ? 'Ask questions about the current report. The AI answers from the collected findings.'
      : 'Load an analysis report first (click any item in the sidebar or Reports tab), then return here to ask questions.'
    }</p>
    ${hasReport ? `
    <div class="chat-wrap">
      <div id="chat-messages" class="chat-messages"></div>
      <div class="chat-input-row">
        <input id="chat-input" type="text" placeholder="Ask about the venture, market size, founders..." autocomplete="off">
        <button id="chat-send" class="analyze-btn" style="padding:10px 16px;white-space:nowrap">Ask</button>
      </div>
    </div>` : `
    <div class="empty-state" style="margin-top:40px">
      <div class="empty-icon">💬</div>
      <div class="empty-text">No report loaded. Run an analysis first.</div>
    </div>`}`;

  if (hasReport) {
    renderChatHistory();
    const ci = $('chat-input');
    const cs = $('chat-send');
    if (ci) ci.addEventListener('keydown', e => { if (e.key === 'Enter') { e.preventDefault(); sendChatMessage(); } });
    if (cs) cs.addEventListener('click', sendChatMessage);
  }
}

function renderChatHistory() {
  const msgs = $('chat-messages');
  if (!msgs) return;
  msgs.innerHTML = '';
  state.chatHistory.forEach(({ role, content }) => appendChatBubble(role, content, false));
  msgs.scrollTop = msgs.scrollHeight;
}

function appendChatBubble(role, content, animate = true) {
  const msgs = $('chat-messages');
  if (!msgs) return null;
  const el      = document.createElement('div');
  el.className  = `chat-bubble chat-${role}`;
  if (animate) el.style.opacity = '0';
  el.innerHTML  = role === 'assistant'
    ? (window.marked ? marked.parse(content) : `<pre>${escapeHtml(content)}</pre>`)
    : escapeHtml(content);
  msgs.appendChild(el);
  if (animate) requestAnimationFrame(() => { el.style.transition = 'opacity 0.2s'; el.style.opacity = '1'; });
  msgs.scrollTop = msgs.scrollHeight;
  return el;
}

async function sendChatMessage() {
  const input = $('chat-input');
  const msg   = input ? input.value.trim() : '';
  if (!msg || !state.chatJobId) return;
  if (input) input.value = '';

  state.chatHistory.push({ role: 'user', content: msg });
  appendChatBubble('user', msg);

  const bubble = appendChatBubble('assistant', '…');
  let buffer   = '';

  if (state.chatStreamController) state.chatStreamController.abort();
  const ctrl = new AbortController();
  state.chatStreamController = ctrl;

  try {
    const res = await fetch(`${API_BASE}/chat`, {
      method:  'POST',
      headers: authHeaders({ 'Content-Type': 'application/json' }),
      body:    JSON.stringify({ job_id: state.chatJobId, message: msg, history: state.chatHistory.slice(-10) }),
      signal:  ctrl.signal,
    });
    if (!res.ok || !res.body) throw new Error(`Chat API error ${res.status}`);

    const reader  = res.body.getReader();
    const decoder = new TextDecoder();
    let raw = '';

    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      raw += decoder.decode(value, { stream: true });
      let b;
      while ((b = raw.indexOf('\n\n')) !== -1) {
        const frame = raw.slice(0, b);
        raw = raw.slice(b + 2);
        const line = frame.split('\n').find(l => l.startsWith('data:'));
        if (!line) continue;
        try {
          const ev = JSON.parse(line.slice(5).trim());
          if (ev.type === 'token' && bubble) {
            buffer += ev.content || '';
            bubble.innerHTML = window.marked ? marked.parse(buffer) : escapeHtml(buffer);
            const cm = $('chat-messages');
            if (cm) cm.scrollTop = cm.scrollHeight;
          }
          if (ev.type === 'done') break;
        } catch { /* skip malformed */ }
      }
    }
    state.chatHistory.push({ role: 'assistant', content: buffer });
  } catch (ex) {
    if (ex.name !== 'AbortError' && bubble) {
      bubble.textContent = `Error: ${ex.message}`;
      bubble.style.color = '#fca5a5';
    }
  } finally {
    if (state.chatStreamController === ctrl) state.chatStreamController = null;
  }
}

// ── Ollama connectivity check ────────────────────────────────────────────────
let _ollamaOnline   = null;   // null = unknown, true/false
let _ollamaChecking = false;

async function checkOllamaStatus() {
  if (_ollamaChecking) return;
  _ollamaChecking = true;
  try {
    // Ollama's /api/tags endpoint returns 200 when the daemon is up
    const res = await fetch('http://127.0.0.1:11434/api/tags', { signal: AbortSignal.timeout(3000) });
    const wasOnline = _ollamaOnline;
    _ollamaOnline = res.ok;
    if (!_ollamaOnline && wasOnline !== false) {
      // Transition to offline — surface it
      addEvent({ type: 'error', text: 'Ollama is offline. Local AI models are unavailable. Start Ollama and retry.' });
      pushLocalNotification('error', 'Ollama Offline', 'Local AI models are unreachable. Start the Ollama daemon to resume analysis.');
    } else if (_ollamaOnline && wasOnline === false) {
      addEvent({ type: 'system', text: 'Ollama reconnected. Local AI models are available.' });
      pushLocalNotification('done', 'Ollama Online', 'Ollama daemon is back online.');
    }
  } catch {
    const wasOnline = _ollamaOnline;
    _ollamaOnline = false;
    if (wasOnline !== false) {
      addEvent({ type: 'error', text: 'Ollama is unreachable. Ensure the Ollama daemon is running on port 11434.' });
      pushLocalNotification('error', 'Ollama Offline', 'Cannot reach Ollama on port 11434. Start the Ollama daemon.');
    }
  } finally {
    _ollamaChecking = false;
    _renderOllamaStatusPill();
  }
}

function _renderOllamaStatusPill() {
  // Update the sidebar Ollama status pill
  const valEl = document.querySelector('.ollama-val');
  const dotEl = document.querySelector('.ollama-dot');
  if (!valEl || !dotEl) return;
  if (_ollamaOnline === null) {
    valEl.textContent = 'Checking...';
    dotEl.style.background = '#f59e0b';
  } else if (_ollamaOnline) {
    valEl.innerHTML = '<div class="ollama-dot" style="background:#10b981"></div>Online';
  } else {
    valEl.innerHTML = '<div class="ollama-dot" style="background:#ef4444"></div>Offline';
    valEl.style.color = '#fca5a5';
  }
}

function pushLocalNotification(type, title, body) {
  // Add a notification to local state without a server round-trip
  state.notifications.unshift({
    id:    Math.random().toString(36).slice(2),
    type, title, body,
    ts:    new Date().toISOString(),
    read:  false,
  });
  state.unreadCount = Math.min(state.unreadCount + 1, 99);
  renderNotificationBadge();
}

// ── Settings dashboard ────────────────────────────────────────────────────────
const SETTINGS_DEFAULTS = {
  apiBase:        'http://127.0.0.1:8000',
  requestTimeout: '180',
  streamTimeout:  '300',
  autoScroll:     true,
  darkTheme:      true,
};
const SETTINGS_KEY = 'ventureanalyst.settings';

function loadSettings() {
  try { return { ...SETTINGS_DEFAULTS, ...JSON.parse(localStorage.getItem(SETTINGS_KEY) || '{}') }; }
  catch { return { ...SETTINGS_DEFAULTS }; }
}

function saveSettings(values) {
  localStorage.setItem(SETTINGS_KEY, JSON.stringify(values));
}

function renderSettingsView() {
  try {
  const body = $('settings-body');
  if (!body) { console.warn('[Settings] #settings-body not found in DOM'); return; }
  const s = loadSettings();

  body.innerHTML = `
    <div class="settings-group">
      <div class="settings-group-label">Connection</div>
      <div class="settings-row">
        <div class="settings-row-info">
          <div class="settings-row-label">API Base URL</div>
          <div class="settings-row-desc">FastAPI backend endpoint. Restart may be required after changing.</div>
        </div>
        <input id="st-api-base" class="settings-input" type="url"
          value="${escapeHtml(s.apiBase)}" placeholder="http://127.0.0.1:8000">
      </div>
      <div class="settings-row">
        <div class="settings-row-info">
          <div class="settings-row-label">Request Timeout (s)</div>
          <div class="settings-row-desc">Maximum seconds to wait for a non-streaming API response.</div>
        </div>
        <input id="st-req-timeout" class="settings-input" type="number"
          min="10" max="600" value="${escapeHtml(s.requestTimeout)}">
      </div>
      <div class="settings-row">
        <div class="settings-row-info">
          <div class="settings-row-label">Stream Timeout (s)</div>
          <div class="settings-row-desc">How long to keep an SSE stream open before auto-closing.</div>
        </div>
        <input id="st-stream-timeout" class="settings-input" type="number"
          min="30" max="1800" value="${escapeHtml(s.streamTimeout)}">
      </div>
    </div>

    <div class="settings-group">
      <div class="settings-group-label">Interface</div>
      <div class="settings-row">
        <div class="settings-row-info">
          <div class="settings-row-label">Auto-scroll Orchestration Feed</div>
          <div class="settings-row-desc">Automatically scroll the event feed to the latest event as analysis runs.</div>
        </div>
        <label class="settings-toggle" aria-label="Auto-scroll toggle">
          <input id="st-autoscroll" type="checkbox" ${s.autoScroll ? 'checked' : ''}>
          <div class="settings-toggle-track"></div>
          <div class="settings-toggle-thumb"></div>
        </label>
      </div>
      <div class="settings-row">
        <div class="settings-row-info">
          <div class="settings-row-label">Dark Theme</div>
          <div class="settings-row-desc">The interface is optimised for dark environments. Disabling will use the system default.</div>
        </div>
        <label class="settings-toggle" aria-label="Dark theme toggle">
          <input id="st-dark-theme" type="checkbox" ${s.darkTheme ? 'checked' : ''}>
          <div class="settings-toggle-track"></div>
          <div class="settings-toggle-thumb"></div>
        </label>
      </div>
    </div>

    <div class="settings-group">
      <div class="settings-group-label">Data &amp; Cache</div>
      <div class="settings-row">
        <div class="settings-row-info">
          <div class="settings-row-label">Clear Local Storage</div>
          <div class="settings-row-desc">Removes your session token, cached user data, and all locally stored settings. You will be signed out.</div>
        </div>
        <button class="settings-btn settings-btn-danger" id="st-clear-storage">Clear &amp; Sign Out</button>
      </div>
    </div>

    <div class="settings-actions">
      <button class="settings-btn settings-btn-primary" id="st-save">Save Settings</button>
      <button class="settings-btn settings-btn-secondary" id="st-reset">Reset Defaults</button>
      <div class="settings-save-indicator" id="st-saved-indicator">
        <svg viewBox="0 0 16 16" width="12" height="12" fill="none" stroke="#34d399" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">
          <path d="M13.5 4.5 6.5 11.5 2.5 7.5"/>
        </svg>
        Saved
      </div>
    </div>`;

  const saveBtn  = $('st-save');
  const resetBtn = $('st-reset');
  const clearBtn = $('st-clear-storage');

  if (saveBtn) {
    saveBtn.addEventListener('click', () => {
      const vals = {
        apiBase:        ($('st-api-base')?.value || '').trim()         || SETTINGS_DEFAULTS.apiBase,
        requestTimeout: ($('st-req-timeout')?.value || '').trim()     || SETTINGS_DEFAULTS.requestTimeout,
        streamTimeout:  ($('st-stream-timeout')?.value || '').trim()  || SETTINGS_DEFAULTS.streamTimeout,
        autoScroll:     $('st-autoscroll')?.checked ?? true,
        darkTheme:      $('st-dark-theme')?.checked ?? true,
      };
      saveSettings(vals);
      const ind = $('st-saved-indicator');
      if (ind) {
        ind.classList.add('visible');
        setTimeout(() => ind.classList.remove('visible'), 2200);
      }
    });
  }

  if (resetBtn) {
    resetBtn.addEventListener('click', () => {
      saveSettings(SETTINGS_DEFAULTS);
      renderSettingsView();
    });
  }

  if (clearBtn) {
    clearBtn.addEventListener('click', () => {
      if (!confirm('This will clear all local data and sign you out. Continue?')) return;
      localStorage.clear();
      window.location.reload();
    });
  }
  } catch (err) {
    console.error('[Settings] renderSettingsView crashed:', err);
    const body2 = $('settings-body');
    if (body2) body2.innerHTML = `<div class="empty-text" style="color:#fca5a5;padding:24px">Settings failed to render: ${escapeHtml(err?.message || String(err))}</div>`;
  }
}

// ── View switching ────────────────────────────────────────────────────────────
// CRITICAL: uses $$() (querySelectorAll), NOT $() (getElementById)
function switchView(viewName) {
  state.currentView = viewName;
  $$('.nav-tab').forEach(t => t.classList.toggle('active', t.dataset.view === viewName));
  $$('.app-view').forEach(v => v.classList.toggle('active-view', v.id === 'view-' + viewName));

  const reportPanel = $('report-panel');
  if (reportPanel) reportPanel.classList.toggle('hidden', viewName !== 'analyze');
  const ws = $('workspace');
  if (ws) ws.classList.toggle('workspace-wide', viewName !== 'analyze');

  if (viewName === 'reports')  loadReports();
  if (viewName === 'agents')   renderAgentsDashboard();
  if (viewName === 'chats')    renderChatsView();
  if (viewName === 'settings') renderSettingsView();
}

// ── System stats ──────────────────────────────────────────────────────────────
async function pollSystemStats() {
  try {
    const res   = await fetch(`${API_BASE}/system-stats`);
    if (!res.ok) throw new Error(`${res.status}`);
    const stats = await res.json();
    updateMetric('cpu',  stats.cpu?.percent,  `${Math.round(clampPercent(stats.cpu?.percent))}%`);
    updateMetric('ram',  stats.ram?.percent,  `${stats.ram?.used_gb ?? '--'} / ${stats.ram?.total_gb ?? '--'} GB`);
    updateMetric('vram', stats.vram?.percent, `${stats.vram?.used_gb ?? '--'} / ${stats.vram?.total_gb ?? '--'} GB`);
  } catch { /* non-fatal */ }
}

function updateMetric(key, percent, label) {
  const fill = $(`${key}-metric-fill`);
  const val  = $(`${key}-metric-val`);
  if (fill) fill.style.width = `${clampPercent(percent)}%`;
  if (val)  val.textContent  = label;
}

function startSystemStatsPolling() {
  if (state.statsTimer) clearInterval(state.statsTimer);
  pollSystemStats();
  state.statsTimer = setInterval(pollSystemStats, 3000);
}

// ── Event wiring ──────────────────────────────────────────────────────────────
function setupEvents() {
  // Auth
  $$('[data-auth-tab]').forEach(t => t.addEventListener('click', () => setAuthMode(t.dataset.authTab)));
  $('login-form')?.addEventListener('submit', handleLogin);
  $('register-form')?.addEventListener('submit', handleRegister);
  $('logout-button')?.addEventListener('click', logout);

  // Profile menu
  $('profile-button')?.addEventListener('click', e => {
    e.stopPropagation();
    $('profile-menu')?.classList.toggle('open');
  });
  document.addEventListener('click', () => $('profile-menu')?.classList.remove('open'));

  // Nav tabs — each tab calls switchView with its data-view attribute
  $$('.nav-tab').forEach(t => t.addEventListener('click', () => {
    const view = t.dataset.view;
    if (view) switchView(view);
  }));

  // Analyze
  $('analysis-input')?.addEventListener('keydown', e => {
    if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') { e.preventDefault(); startAnalysis(); }
  });
  $('analyze-btn')?.addEventListener('click', startAnalysis);
  $('new-btn')?.addEventListener('click', () => { switchView('analyze'); resetAnalysis(true); });
  $('refresh-reports-btn')?.addEventListener('click', loadReports);

  // HITL
  $('hitl-submit')?.addEventListener('click', resumeAnalysis);
  $('hitl-continue')?.addEventListener('click', continueAnalysis);
  $('hitl-input')?.addEventListener('keydown', e => { if (e.key === 'Enter') { e.preventDefault(); resumeAnalysis(); } });

  // Notifications
  $('notif-btn')?.addEventListener('click', e => {
    e.stopPropagation();
    fetchNotifications().then(() => toggleNotificationPanel());
  });
}

// ── Boot ──────────────────────────────────────────────────────────────────────
async function bootAuthenticatedUI() {
  updateProfile();
  startSystemStatsPolling();
  // Check Ollama status on boot, then re-check every 30 s
  checkOllamaStatus();
  setInterval(checkOllamaStatus, 30000);
  await refreshCurrentUser();
  await loadHistory();
  await fetchNotifications(true);
}

document.addEventListener('DOMContentLoaded', async () => {
  console.log('[BOOT] DOMContentLoaded fired');
  try {
    // ── Subsystem 1: sidebar ─────────────────────────────────────────────
    try { buildSidebar();     } catch (e) { console.error('[BOOT] buildSidebar failed:', e); }
    // ── Subsystem 2: suggestions ─────────────────────────────────────────
    try { buildSuggestions(); } catch (e) { console.error('[BOOT] buildSuggestions failed:', e); }
    // ── Subsystem 3: event wiring ─────────────────────────────────────────
    try { setupEvents();      } catch (e) { console.error('[BOOT] setupEvents failed:', e); }
    // ── Subsystem 4: agent reset ──────────────────────────────────────────
    try { resetAgents();      } catch (e) { console.error('[BOOT] resetAgents failed:', e); }
    // ── Subsystem 5: profile ──────────────────────────────────────────────
    try { updateProfile();    } catch (e) { console.error('[BOOT] updateProfile failed:', e); }

    console.log('[BOOT] Core subsystems initialized. Token present:', !!state.token);

    if (!state.token) {
      showAuthOverlay();
      startSystemStatsPolling();
      // Still check Ollama even when logged out so the pill is accurate
      checkOllamaStatus();
      setInterval(checkOllamaStatus, 30000);
      return;
    }

    hideAuthOverlay();
    await bootAuthenticatedUI();
  } catch (err) {
    console.error('[BOOT] Fatal initialization error:', err);
    const body = document.body;
    if (body) {
      const errBanner = document.createElement('div');
      errBanner.style.cssText = 'position:fixed;top:0;left:0;right:0;padding:12px 20px;background:#ef4444;color:#fff;font-size:13px;z-index:9999;font-family:monospace;white-space:pre-wrap';
      errBanner.textContent   = `[BOOT CRASH] ${err?.message || err}\nCheck DevTools Console (F12) for the full stack trace.`;
      body.appendChild(errBanner);
    }
  }
});
