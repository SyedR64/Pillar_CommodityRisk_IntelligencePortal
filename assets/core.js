/* ═══════════════════════════════════════════════════════════════════════════
   Pillar GTM — core runtime of the shell (ES module, no build step)
   Exports: Data, Fmt, UI, Maps, Charts, App
   The role in view ("Viewing as") comes from assets/session.js; which screens it opens comes from modules/registry.js
   LEVELS, handed over by app.html (App.levels).
   ═══════════════════════════════════════════════════════════════════════════ */
import { Session } from './session.js?v=20261217e';
const $ = (s, r = document) => r.querySelector(s);
const $$ = (s, r = document) => Array.from(r.querySelectorAll(s));
export const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
const BASE = new URL('.', import.meta.url).href.replace(/assets\/$/, '');

/* ── Icons (inline SVG, currentColor) ─────────────────────────────────────── */
const svgI = d => `<svg viewBox="0 0 16 16" width="16" height="16" aria-hidden="true" focusable="false" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round">${d}</svg>`;
export const ICON = {
  search: svgI('<circle cx="7" cy="7" r="4.5"/><path d="m10.5 10.5 3 3"/>'),
  play: svgI('<path d="M5 3.5v9l7-4.5z" fill="currentColor" stroke="none"/>'),
  stop: svgI('<rect x="4" y="4" width="8" height="8" rx="1.5" fill="currentColor" stroke="none"/>'),
  panel: svgI('<rect x="2" y="2.5" width="12" height="11" rx="2"/><path d="M10 2.5v11"/>'),
  sun: svgI('<circle cx="8" cy="8" r="3"/><path d="M8 1.5v1.5M8 13v1.5M1.5 8H3M13 8h1.5M3.4 3.4l1 1M11.6 11.6l1 1M3.4 12.6l1-1M11.6 4.4l1-1"/>'),
  moon: svgI('<path d="M13 9.6A5.5 5.5 0 0 1 6.4 3a5.5 5.5 0 1 0 6.6 6.6z"/>'),
  close: svgI('<path d="m4 4 8 8M12 4l-8 8"/>'),
};

/* ── Theme ────────────────────────────────────────────────────────────────────
   One preference for every page: html[data-sys-theme] = 'light' | 'dark', saved under localStorage 'pillar-theme'
   (light by default, like the site; an explicit saved choice wins). system.css swaps the tokens; html[data-theme] is
   mirrored for older module CSS hooks. Whoever flips the attribute (the console toggle, the frame, the assistant),
   Theme.watch callers hear it: maps swap their tiles in place, so a view keeps its filters and selection. */
const THEME_KEY = 'pillar-theme';
export const Theme = {
  key: THEME_KEY,
  get: () => document.documentElement.dataset.sysTheme === 'dark' ? 'dark' : 'light',
  saved() { try { const t = localStorage.getItem(THEME_KEY); return t === 'dark' || t === 'light' ? t : null; } catch { return null; } },
  apply(t) {
    const h = document.documentElement, v = t === 'dark' ? 'dark' : 'light';
    if (h.dataset.sysTheme !== v) h.dataset.sysTheme = v;
    if (h.dataset.theme !== v) h.dataset.theme = v;
    document.querySelector('meta[name="theme-color"]')?.setAttribute('content', v === 'dark' ? '#1b221b' : '#f1f2ee');
  },
  set(t) {
    const F = globalThis.PillarFrame;
    if (F && typeof F.setTheme === 'function') { try { F.setTheme(t); } catch { /* frame without a theme API */ } }
    Theme.apply(t);
    try { localStorage.setItem(THEME_KEY, Theme.get()); } catch { /* storage blocked: this page only */ }
  },
  toggle() { Theme.set(Theme.get() === 'dark' ? 'light' : 'dark'); },
  _fns: new Set(), _mo: null,
  /** fn(theme) on every change of html[data-sys-theme]; returns an unsubscribe function. */
  watch(fn) {
    Theme._fns.add(fn);
    if (!Theme._mo && typeof MutationObserver !== 'undefined') {
      let last = Theme.get();
      Theme._mo = new MutationObserver(() => { const t = Theme.get(); if (t === last) return; last = t; Theme.apply(t); for (const f of Theme._fns) { try { f(t); } catch (e) { console.debug(e); } } });
      Theme._mo.observe(document.documentElement, { attributes: true, attributeFilter: ['data-sys-theme'] });
    }
    return () => Theme._fns.delete(fn);
  },
};

/* ── Shared fetches ─────────────────────────────────────────────────────────
   data/manifest.json is read by the frame, the rail, the assistant and the home view: Data.manifest() keeps one
   promise per page (shared across module instances via globalThis), and plain fetch() calls for that exact URL are
   answered from the same request, so the file is downloaded once. Snapshots in data/live/ share one map with
   assets/live.js. */
const SHARED = globalThis.__pillarShared || (globalThis.__pillarShared = { manifest: null, manifestJson: null });
const nativeFetch = globalThis.__pillarNativeFetch || (globalThis.__pillarNativeFetch = globalThis.fetch.bind(globalThis));
const MANIFEST_URL = BASE + 'data/manifest.json';
function manifestText() {
  if (!SHARED.manifest) {
    const p = nativeFetch(MANIFEST_URL, { cache: 'no-cache' }).then(r => { if (!r.ok) throw new Error(`Dataset manifest not found (${r.status})`); return r.text(); });
    SHARED.manifest = p; p.catch(() => { if (SHARED.manifest === p) SHARED.manifest = null; });
  }
  return SHARED.manifest;
}
if (!globalThis.__pillarFetchShim) {
  globalThis.__pillarFetchShim = true;
  globalThis.fetch = function (input, init) {
    try {
      const raw = typeof input === 'string' || input instanceof URL ? String(input) : input?.url;
      const method = String(init?.method || (typeof input === 'object' && !(input instanceof URL) && input?.method) || 'GET').toUpperCase();
      if (raw && method === 'GET' && new URL(raw, location.href).href === MANIFEST_URL) {
        return manifestText().then(t => new Response(t, { status: 200, headers: { 'Content-Type': 'application/json' } }), () => nativeFetch(input, init));
      }
    } catch { /* not a URL we share */ }
    return nativeFetch(input, init);
  };
}

/* ── Data ─────────────────────────────────────────────────────────────────── */
const _cache = new Map();
export const Data = {
  /** Load data/<name>.json (a name with a slash, e.g. 'agent/catalog', reads data/<path>.json). Decodes the columnar format transparently. */
  async load(name) {
    if (_cache.has(name)) return _cache.get(name);
    if (name === 'manifest') return Data.manifest();
    const p = (async () => {
      const path = `data/${name}.json`;
      const r = await fetch(BASE + path, { cache: 'no-cache' });
      if (!r.ok) throw new Error(`Dataset ${name} not found (${r.status})`);
      const j = await r.json();
      return Data.decode(j);
    })();
    _cache.set(name, p);
    p.catch(() => _cache.delete(name));
    return p;
  },
  async _exists(path) { try { const r = await fetch(BASE + path, { method: 'HEAD', cache: 'no-cache' }); return r.ok; } catch { return false; } },
  /** Research files are {meta, items,...}; legacy tables are arrays or columnar. */
  decode(j) {
    if (j && j.format === 'columnar') {
      const { cols, enums, rows } = j;
      const out = rows.map(r => { const o = {}; for (let i = 0; i < cols.length; i++) { const c = cols[i]; let v = r[i]; if (v != null && enums[c]) v = enums[c][v]; o[c] = v; } return o; });
      return j.meta ? { meta: j.meta, items: out } : out;   // wrapped datasets keep {meta, items}
    }
    return j;
  },
  /** Load a research dataset and return {meta, items, ...}; tolerant of missing files (returns null). */
  async research(name) { try { return await Data.load(name); } catch (e) { console.debug(e.message); return null; } },
  /** data/manifest.json, fetched once per page however many callers ask (frame, rail, counter, assistant, home). */
  manifest() {
    if (!SHARED.manifestJson) { const p = manifestText().then(t => JSON.parse(t)); SHARED.manifestJson = p; p.catch(() => { if (SHARED.manifestJson === p) SHARED.manifestJson = null; }); }
    return SHARED.manifestJson;
  },
  clear() { _cache.clear(); },
};

/* ── Formatting ───────────────────────────────────────────────────────────── */
const parseDate = v => { if (v instanceof Date) return v; const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(String(v || '').trim()); return m ? new Date(+m[1], +m[2] - 1, +m[3]) : new Date(v); };
export const Fmt = {
  num: (n, d = 0) => n == null || isNaN(n) ? '—' : Number(n).toLocaleString('en-US', { maximumFractionDigits: d, minimumFractionDigits: d }),
  compact: n => n == null || isNaN(n) ? '—' : Math.abs(n) >= 1e9 ? (n / 1e9).toFixed(n % 1e9 === 0 ? 0 : 1) + 'B' : Math.abs(n) >= 1e6 ? (n / 1e6).toFixed(Math.abs(n) >= 1e8 ? 0 : 1) + 'M' : Math.abs(n) >= 1e3 ? (n / 1e3).toFixed(Math.abs(n) >= 1e5 ? 0 : 1) + 'K' : String(Math.round(n)),
  money: (n, d) => n == null || isNaN(n) ? '—' : '$' + Fmt.compact(n),
  moneyFull: n => n == null || isNaN(n) ? '—' : '$' + Number(n).toLocaleString('en-US', { maximumFractionDigits: 0 }),
  pct: (n, d = 0) => n == null || isNaN(n) ? '—' : (Number(n) * (Math.abs(n) <= 1.5 ? 100 : 1)).toFixed(d) + '%',
  pct1: n => Fmt.pct(n, 1),
  date: s => { if (!s) return '—'; const d = parseDate(s); return isNaN(d) ? esc(s) : d.toLocaleDateString('en-US', { month: 'short', day: 'numeric', year: 'numeric' }); },
  dateShort: s => { if (!s) return '—'; const d = parseDate(s); return isNaN(d) ? esc(s) : d.toLocaleDateString('en-US', { month: 'short', day: 'numeric' }); },
  title: s => String(s ?? '').toLowerCase().replace(/\b([a-z])/g, m => m.toUpperCase()).replace(/\b(Llc|Llp|Inc|Pc|Lp|Md|Do|Dds|Rn|Np|Hvac|Nyc|Ct|Ma|Ri|Nh|Me|Vt|Pa|Nj|Ny|Md|Cet|Ii|Iii|Iv)\b/g, m => m.toUpperCase()),
  days: s => { if (!s) return null; const d = parseDate(s); if (isNaN(d)) return null; const t = new Date(); t.setHours(0, 0, 0, 0); return Math.round((d - t) / 864e5); },
  score: (v, color) => `<span class="score" style="--sc:${color || Fmt.scoreColor(v)}"><span class="bar"><i style="width:${Math.max(0, Math.min(100, v || 0))}%"></i></span>${v == null ? '—' : Math.round(v)}</span>`,
  scoreColor: v => v >= 80 ? 'var(--green)' : v >= 60 ? 'var(--accent)' : v >= 40 ? 'var(--amber)' : 'var(--dim)',
  /** Tier chip: a .sys-chip status chip (Tier 1 good · 2 info · 3 warn · 4 neutral); .chip.t<n> kept for module CSS hooks. */
  tier: t => { const s = String(t ?? '').toLowerCase(); const n = (s.match(/\d/) || ['4'])[0]; const st = { 1: ' sys-chip--good', 2: ' sys-chip--info', 3: ' sys-chip--warn' }[n] || ''; return `<span class="sys-chip${st} chip t${n}">${esc(t)}</span>`; },
  /** Chip: a neutral .sys-chip, or with a colour a .sys-chip--soft tinted by that accent (data-co derives the text-safe shade). */
  chip: (t, color) => color ? `<span class="sys-chip sys-chip--soft chip" data-co="" style="--co:${color};--cc:${color}">${esc(t)}</span>` : `<span class="sys-chip chip">${esc(t)}</span>`,
  list: (a, n = 3) => Array.isArray(a) ? a.slice(0, n).map(x => esc(x)).join(', ') + (a.length > n ? ` +${a.length - n}` : '') : esc(a),
  link: (u, t) => u ? `<a href="${esc(u)}" target="_blank" rel="noopener">${esc(t || (new URL(u, 'https://x').hostname.replace('www.', '')))}</a>` : '—',
  host: u => { try { return new URL(u).hostname.replace('www.', ''); } catch { return ''; } },
};

/* ── UI components ────────────────────────────────────────────────────────── */
/* Every helper writes system.css components (.sys-card, .sys-kpi, .sys-table, .sys-chip, .sys-btn, .sys-note,
   .sys-est …) and keeps the old console class on the same element (class="sys-card panel") so module CSS hooks such
   as `.m-ts .ikpis .kpi .value` keep matching. Look comes from system.css; app.css only lays the console out.
   Old → system map: UNIFIED.md §8. */
const NOTE_KIND = { warn: 'warn', good: 'good', bad: 'bad', brand: 'co', info: 'info' };
const btnCls = (variant = 'secondary', size = 'sm', legacy = '') => `sys-btn sys-btn--${variant}${size ? ` sys-btn--${size}` : ''} btn${legacy ? ' ' + legacy : ''}`;
export const UI = {
  btnCls,
  kpi: ({ label, value, sub, delta, color, spark, small }) => `<div class="sys-kpi kpi"${color ? ` style="--kc:${color}"` : ''}><div class="sys-kpi-label label">${color ? `<span class="sys-dot" style="--co:${color}" aria-hidden="true"></span>` : ''}${esc(label)}</div><div class="sys-kpi-value value">${value}${small ? `<small>${esc(small)}</small>` : ''}${delta != null ? `<span class="sys-delta ${delta > 0 ? 'sys-delta--up delta up' : delta < 0 ? 'sys-delta--down delta down' : 'sys-muted delta flat'}">${delta > 0 ? '▲' : delta < 0 ? '▼' : '•'} ${esc(typeof delta === 'number' ? Math.abs(delta) : delta)}</span>` : ''}</div>${sub ? `<div class="sys-kpi-sub sub">${sub}</div>` : ''}${spark ? `<div class="spark">${spark}</div>` : ''}</div>`,
  kpis: items => `<div class="sys-kpis kpis">${items.map(UI.kpi).join('')}</div>`,
  /** Card with a head (title, sub, actions), a body and a source line. accent → the module accent bar (.sys-card[data-co]). */
  panel: ({ title, sub, actions, body, foot, cls = '', id = '', accent = false, flush = false, scroll = false }) => `<section class="sys-card panel${accent ? ' accent' : ''}${cls ? ' ' + cls : ''}"${accent ? ' data-co=""' : ''}${id ? ` id="${id}"` : ''}>${title ? `<div class="panel-head"><div class="panel-title"><h3 class="sys-card-title">${title}</h3>${sub ? `<div class="sys-card-body sub">${sub}</div>` : ''}</div>${actions ? `<div class="actions">${actions}</div>` : ''}</div>` : ''}<div class="panel-body${flush ? ' flush' : ''}${scroll ? ' scroll' : ''}">${body}</div>${foot ? `<div class="sys-src panel-foot">${foot}</div>` : ''}</section>`,
  /** A source line, marked data-src: the shell moves it into the Sources drawer (copy rule 4), never left on the page. */
  source: (text, url, asof) => `<span class="src" data-src>${url ? Fmt.link(url, text) : esc(text)}${asof ? ` · as of ${esc(asof)}` : ''}</span>`,
  /** View heading: .sys-h1 + .sys-lead, status chips in .sys-chips, buttons in .sys-actions. */
  pageHead: ({ title, sub, actions, chips }) => `<header class="page-head"><div class="page-head-copy"><h1 class="sys-h1">${title}</h1>${sub ? `<div class="sys-lead sub">${sub}</div>` : ''}${chips ? `<div class="sys-chips chips">${chips}</div>` : ''}</div>${actions ? `<div class="sys-actions actions">${actions}</div>` : ''}</header>`,
  empty: msg => `<div class="empty">${esc(msg || 'No data')}</div>`,
  loading: msg => `<div class="loading" role="status"><div class="spinner" aria-hidden="true"></div>${esc(msg || 'Loading…')}</div>`,
  /** Note: '' or 'info' → .sys-note--info, 'warn', 'good', 'bad', 'brand' (→ .sys-note--co, the module accent). */
  note: (html, kind = '') => `<div class="sys-note sys-note--${NOTE_KIND[kind] || 'info'} note${kind ? ' ' + kind : ''}">${html}</div>`,
  kv: obj => `<dl class="kv">${Object.entries(obj).filter(([k, v]) => v != null && v !== '' && !(Array.isArray(v) && !v.length)).map(([k, v]) => `<dt>${esc(k)}</dt><dd>${Array.isArray(v) ? `<span class="sys-chips">${v.map(x => `<span class="sys-chip chip">${esc(x)}</span>`).join('')}</span>` : v}</dd>`).join('')}</dl>`,
  timeline: items => `<div class="timeline">${items.map(i => `<div class="tl-item" style="${i.color ? `--cc:${i.color}` : ''}"><div class="d">${esc(i.date)}</div><div class="e">${i.html || esc(i.text)}</div></div>`).join('')}</div>`,
  toast(msg, ms = 2600, key = '') { if (key) document.querySelector(`.toast[data-k="${key}"]`)?.remove(); const t = document.createElement('div'); t.className = 'sys-note sys-note--info toast'; if (key) t.dataset.k = key; t.setAttribute('role', 'status'); t.textContent = msg; document.body.appendChild(t); setTimeout(() => t.remove(), ms); },
  /** Sources and Method drawers (OS_SPEC 4.8): a screen marks an element data-src or data-method and the shell moves it
      there after the render; these add one item directly (HTML string or element). setAsOf puts the screen's one as-of
      chip in the header (an element marked data-asof does the same). All three are cleared on every route change. */
  addSource: item => Drawers.add('src', item),
  addMethod: item => Drawers.add('method', item),
  setAsOf: text => Drawers.setAsOf(text),
  /** Segmented choice: .sys-chip buttons in a .sys-chips group; the pressed one is the selected (ink) chip. */
  seg(el, options, value, onChange) { el.innerHTML = `<div class="sys-chips seg" role="group">${options.map(o => `<button type="button" data-v="${esc(o.value)}" class="sys-chip${o.value === value ? ' active' : ''}" aria-pressed="${o.value === value}">${esc(o.label)}</button>`).join('')}</div>`; $$('button', el).forEach(b => b.onclick = () => { $$('button', el).forEach(x => { x.classList.toggle('active', x === b); x.setAttribute('aria-pressed', String(x === b)); }); onChange(b.dataset.v); }); },
  /** Filter bar. filters: [{key,label,type:'select'|'search'|'toggle',options:[{value,label}],value}] → .sys-input / .sys-field / pressed .sys-chip */
  filters(el, filters, onChange) {
    el.innerHTML = `<div class="sys-filters filters">${filters.map(f => f.type === 'search' ? `<input class="sys-input" type="search" data-k="${f.key}" placeholder="${esc(f.label)}" aria-label="${esc(f.label)}" value="${esc(f.value || '')}">` : f.type === 'toggle' ? `<button type="button" class="sys-chip${f.value ? ' active' : ''}" data-k="${f.key}" data-toggle aria-pressed="${f.value ? 'true' : 'false'}">${esc(f.label)}</button>` : `<label class="sys-field f"><span class="sys-field-label">${esc(f.label)}</span><select class="sys-input" data-k="${f.key}"><option value="">All</option>${(f.options || []).map(o => { const v = typeof o === 'object' ? o.value : o, l = typeof o === 'object' ? o.label : o; return `<option value="${esc(v)}" ${String(f.value) === String(v) ? 'selected' : ''}>${esc(l)}</option>`; }).join('')}</select></label>`).join('')}<span class="sys-src count" data-count></span></div>`;
    const state = Object.fromEntries(filters.map(f => [f.key, f.value ?? (f.type === 'toggle' ? false : '')]));
    const emit = () => onChange(state);
    $$('select', el).forEach(s => s.onchange = () => { state[s.dataset.k] = s.value; emit(); });
    $$('input[type=search]', el).forEach(i => { let t; i.oninput = () => { clearTimeout(t); t = setTimeout(() => { state[i.dataset.k] = i.value; emit(); }, 180); }; });
    $$('[data-toggle]', el).forEach(b => b.onclick = () => { state[b.dataset.k] = !state[b.dataset.k]; b.classList.toggle('active', state[b.dataset.k]); b.setAttribute('aria-pressed', String(!!state[b.dataset.k])); emit(); });
    return { state, setCount: n => { const c = $('[data-count]', el); if (c) c.textContent = n; } };
  },
  /** Sortable, paginated .sys-table in a .sys-table-wrap scroller. columns: [{key,label,fmt(v,row),num,width,wrap,sort(a,b)}] */
  table(el, { columns, rows, pageSize = 50, onRow, selectedKey, rowKey = r => r.id, exportName, sortKey, sortDir = -1, rowClass }) {
    let page = 0, sk = sortKey || null, sd = sortDir, data = rows.slice(), selected = null;
    const sortRows = () => { if (!sk) return; const col = columns.find(c => c.key === sk); const cmp = col?.sort || ((a, b) => { const x = a[sk], y = b[sk]; return typeof x === 'number' && typeof y === 'number' ? x - y : String(x).localeCompare(String(y)); }); const nul = v => v == null || v === '' || (typeof v === 'number' && isNaN(v)); data.sort((a, b) => { const na = nul(a[sk]), nb = nul(b[sk]); if (na && nb) return 0; if (na) return 1; if (nb) return -1; return cmp(a, b) * sd; }); };
    const render = () => {
      sortRows(); const start = page * pageSize, slice = data.slice(start, start + pageSize), pages = Math.max(1, Math.ceil(data.length / pageSize));
      el.innerHTML = `<div class="sys-table-wrap tbl-wrap"><table class="sys-table tbl"><thead><tr>${columns.map(c => `<th data-k="${c.key}" class="${c.num ? 'sys-n num' : ''}${sk === c.key ? ' sorted' : ''}" style="${c.width ? `width:${c.width}` : ''}" tabindex="0" aria-sort="${sk === c.key ? (sd > 0 ? 'ascending' : 'descending') : 'none'}">${esc(c.label)}${sk === c.key ? `<span class="arr" aria-hidden="true">${sd > 0 ? '▲' : '▼'}</span>` : ''}</th>`).join('')}</tr></thead><tbody>${slice.length ? slice.map((r, i) => `<tr data-i="${start + i}" class="${selected != null && rowKey(r) === selected ? 'selected' : ''} ${rowClass ? rowClass(r) : ''}"${onRow ? ` tabindex="0"${selected != null && rowKey(r) === selected ? ' aria-selected="true"' : ''}` : ''}>${columns.map(c => `<td class="${c.num ? 'sys-n num' : ''} ${c.wrap ? 'wrap' : ''}" title="${c.title ? esc(c.title(r)) : ''}">${c.fmt ? c.fmt(r[c.key], r) : esc(r[c.key] ?? '—')}</td>`).join('')}</tr>`).join('') : `<tr><td colspan="${columns.length}"><div class="empty">No rows match</div></td></tr>`}</tbody></table></div><div class="tbl-foot"><span class="sys-src">${Fmt.num(data.length)} ${data.length === 1 ? 'row' : 'rows'}</span>${exportName ? `<button type="button" class="${btnCls('secondary', 'sm', 'xs')}" data-export>⇩ CSV</button>` : ''}<div class="pages"><button type="button" class="${btnCls('ghost', 'sm', 'xs ghost')}" data-pg="-1" aria-label="Previous page" ${page === 0 ? 'disabled' : ''}>‹</button><span class="sys-src">${page + 1} / ${pages}</span><button type="button" class="${btnCls('ghost', 'sm', 'xs ghost')}" data-pg="1" aria-label="Next page" ${page >= pages - 1 ? 'disabled' : ''}>›</button></div></div>`;
      $$('th', el).forEach(th => { th.onclick = () => { const k = th.dataset.k; if (sk === k) sd = -sd; else { sk = k; sd = -1; } page = 0; render(); $(`th[data-k="${CSS.escape(k)}"]`, el)?.focus({ preventScroll: true }); }; th.onkeydown = e => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); th.onclick(); } }; });
      $$('[data-pg]', el).forEach(b => b.onclick = () => { page = Math.max(0, Math.min(Math.ceil(data.length / pageSize) - 1, page + Number(b.dataset.pg))); render(); });
      $$('tbody tr', el).forEach(tr => { tr.onclick = () => { const r = data[Number(tr.dataset.i)]; if (!r) return; selected = rowKey(r); $$('tbody tr', el).forEach(x => { x.classList.toggle('selected', x === tr); if (onRow) x.toggleAttribute('aria-selected', x === tr); }); onRow && onRow(r); }; if (onRow) tr.onkeydown = e => { if ((e.key === 'Enter' || e.key === ' ') && e.target === tr) { e.preventDefault(); tr.onclick(); } }; });
      const ex = $('[data-export]', el); if (ex) ex.onclick = () => UI.exportCSV(data, columns, exportName);
    };
    render();
    return { update(newRows) { data = newRows.slice(); page = 0; render(); }, get rows() { return data; }, select(key) { selected = key; render(); } };
  },
  exportCSV(rows, columns, name) {
    const cols = columns ? columns.map(c => c.key) : Object.keys(rows[0] || {});
    const cell = v => { if (v == null) return ''; const s = Array.isArray(v) ? v.join('; ') : typeof v === 'object' ? JSON.stringify(v) : String(v); return /[",\n]/.test(s) ? `"${s.replace(/"/g, '""')}"` : s; };
    const csv = [cols.join(','), ...rows.map(r => cols.map(c => cell(r[c])).join(','))].join('\n');
    const a = document.createElement('a'); a.href = 'data:text/csv;charset=utf-8,' + encodeURIComponent(csv); a.download = `${name || 'export'}_${new Date().toISOString().slice(0, 10)}.csv`; a.click();
    UI.toast(`Exported ${rows.length} rows`);
  },
  /** Selectable list of .sys-card items in a .sys-grid; each card carries its accent as the .sys-card[data-co] top bar. */
  cards(items, { color, onSelect, selectedId } = {}) {
    return `<div class="sys-grid cards">${items.map(i => { const c = i.color || color || 'var(--sys-line-2)'; return `<div class="sys-card sys-card--link card${i.id === selectedId ? ' selected' : ''}" data-co="" data-id="${esc(i.id)}" style="--co:${c};--cc:${c}" tabindex="0" role="button"${i.id === selectedId ? ' aria-pressed="true"' : ''}><div class="sys-card-title t">${i.title}${i.rank != null ? `<span class="sys-num rk">#${i.rank}</span>` : ''}</div>${i.sub ? `<div class="sys-card-body s">${i.sub}</div>` : ''}${i.chips ? `<div class="sys-chips m">${i.chips}</div>` : ''}</div>`; }).join('')}</div>`;
  },
  bindCards(el, items, onSelect) { $$('.card', el).forEach(c => { c.onclick = () => { $$('.card', el).forEach(x => { x.classList.toggle('selected', x === c); x.toggleAttribute('aria-pressed', x === c); }); onSelect(items.find(i => String(i.id) === c.dataset.id)); }; c.onkeydown = e => { if ((e.key === 'Enter' || e.key === ' ') && e.target === c) { e.preventDefault(); c.onclick(); } }; }); },
};

/* ── Inspector (right panel) ──────────────────────────────────────────────── */
export const Inspector = {
  /** Right-hand drawer (#inspector is a .sys-card): accent bar from `color`, sections with .sys-card-label heads, .sys-btn actions.
      Copy rule (OS_SPEC 7, side panel): open, it shows the name, four figures and the next action. The first section
      stays open with its first four figures (a .kv list), and so does a section labelled "Next action"; every other
      section, and the rest of the figures, sit in a closed "Details" section, source sections in a closed "Sources".
      `fold: false` shows every section open (the Sources and Method lists use it). */
  open({ title, sub, color, sections = [], actions = [], fold = true }) {
    const el = $('#inspector'); if (!el) return;
    Drawers.park();   // a Sources or Method list shown here goes back to its hold before the panel is redrawn
    const c = color || 'var(--mc, var(--sys-brand))';
    el.dataset.co = ''; el.style.setProperty('--co', c); el.style.setProperty('--mc', c);
    const sec = s => `<section class="insp-sec">${s.label ? `<h4 class="sys-card-label">${esc(s.label)}</h4>` : ''}${s.html}</section>`;
    const list = sections.filter(s => s && s.html != null && s.html !== '');
    const isAct = s => /^(recommended )?next (action|step)s?$/i.test(String(s.label || '').trim()), isSrc = s => /^sources?$/i.test(String(s.label || '').trim());
    const shut = fold ? list.slice(1).filter(s => !isAct(s)) : [];
    const foldHTML = (name, items, cls) => items.length ? `<details class="sys-fold insp-fold ${cls}"><summary><span>${name}</span></summary>${items.map(sec).join('')}</details>` : '';
    const body = fold ? [list[0], ...list.slice(1).filter(isAct)].filter(Boolean).map(sec).join('') + foldHTML('Details', shut.filter(s => !isSrc(s)), 'insp-more') + foldHTML('Sources', shut.filter(isSrc), 'insp-srcs') : list.map(sec).join('');
    el.innerHTML = `<div class="insp-head" style="--mc:${c}"><div class="grow"><h2 class="sys-card-title">${title}</h2>${sub ? `<div class="sys-kpi-sub sub">${sub}</div>` : ''}</div><button class="${btnCls('ghost', 'sm', 'icon-btn')} sys-btn--icon" type="button" data-close title="Close (Esc)" aria-label="Close inspector">${ICON.close}</button></div><div class="insp-body">${body}</div>${actions.length ? `<div class="insp-actions">${actions.map(a => a.href ? `<a class="${btnCls('secondary', 'sm', 'sm')}" href="${esc(a.href)}" target="_blank" rel="noopener">${a.label}</a>` : `<button type="button" class="${btnCls('secondary', 'sm', 'sm')}" data-act="${esc(a.id)}">${a.label}</button>`).join('')}</div>` : ''}`;
    // the first section's figures past the fourth go to the top of Details
    const first = fold && $('.insp-body > .insp-sec', el), dl = first && $(':scope > dl.kv', first), pairs = dl ? $$(':scope > dt', dl) : [];
    if (pairs.length > 4) {
      const extra = document.createElement('dl'); extra.className = 'kv';
      for (const dt of pairs.slice(4)) { const dd = dt.nextElementSibling; extra.appendChild(dt); if (dd && dd.tagName === 'DD') extra.appendChild(dd); }
      let more = $('.insp-more', el);
      if (!more) { more = document.createElement('details'); more.className = 'sys-fold insp-fold insp-more'; more.innerHTML = '<summary><span>Details</span></summary>'; $$('.insp-body > .insp-sec', el).pop().after(more); }
      const s2 = document.createElement('section'); s2.className = 'insp-sec'; s2.appendChild(extra); $('summary', more).after(s2);
    }
    const wasOpen = el.classList.contains('open');
    el.classList.add('open'); el.setAttribute('aria-hidden', 'false');
    // keyboard: remember what opened the inspector and move focus to its close button; Esc or close hands focus back
    const from = document.activeElement;
    if (!wasOpen || !el.contains(from)) Inspector._from = from && from !== document.body ? from : null;
    if (Inspector._from && Inspector._from.matches?.(':focus-visible')) $('[data-close]', el)?.focus({ preventScroll: true });
    $('[data-close]', el).onclick = () => Inspector.close();
    actions.forEach(a => { if (a.onClick) { const b = $(`[data-act="${a.id}"]`, el); if (b) b.onclick = a.onClick; } });
  },
  close() {
    const el = $('#inspector'); if (!el) return;
    Drawers.park();
    const had = el.contains(document.activeElement);
    el.classList.remove('open'); el.setAttribute('aria-hidden', 'true'); setTimeout(() => { if (!el.classList.contains('open')) el.innerHTML = ''; }, 250);
    const back = Inspector._from; Inspector._from = null;
    if (had && back && back.isConnected) back.focus({ preventScroll: true });
  },
};

/* ── Sources and Method (OS_SPEC 4.8) ─────────────────────────────────────────
   Two header controls on every screen, "Sources" and "Method". After a screen renders (and whenever it adds markup
   later), every element in #content marked data-src moves into the Sources list and every element marked data-method
   into the Method list; a control shows only while its list has an item. An element marked data-asof becomes the one
   as-of chip in the header (its attribute value, or its text) and leaves the page. The lists open in the side panel
   (#inspector); the moved elements keep their own markup and handlers. The assistant widget's own data-src
   attributes (.ch) and lazy images are not marks. Screens can also add items with ctx.ui.addSource / addMethod /
   setAsOf. Everything is cleared on each route change. */
const NOT_A_MARK = /^(IMG|SOURCE|IFRAME|VIDEO|AUDIO|SCRIPT|PICTURE)$/;
const Drawers = {
  _l: null, _hold: null, asof: null, shown: null,
  NAMES: { src: 'Sources', method: 'Method' },
  lists() {
    if (!Drawers._l) {
      const hold = document.createElement('div'); hold.id = 'drawer-hold'; hold.hidden = true; document.body.appendChild(hold);
      Drawers._hold = hold; Drawers._l = {};
      for (const k of ['src', 'method']) { const d = document.createElement('div'); d.className = 'drawer-list'; d.dataset.drawer = k; hold.appendChild(d); Drawers._l[k] = d; }
    }
    return Drawers._l;
  },
  add(kind, item) {
    if (item == null || item === '') return;
    const sec = document.createElement('section'); sec.className = 'insp-sec drawer-item';
    if (typeof item === 'string') sec.innerHTML = item; else sec.appendChild(item);
    Drawers.lists()[kind].appendChild(sec); Drawers.paint();
  },
  setAsOf(text) { Drawers.asof = text == null || text === '' ? null : String(text).replace(/\s+/g, ' ').trim(); Drawers.paint(); },
  collect(root) {
    if (!root || !root.querySelectorAll) return;
    let hit = false;
    for (const el of root.querySelectorAll('[data-src],[data-method],[data-asof]')) {
      if (!root.contains(el) || NOT_A_MARK.test(el.tagName) || el.closest('.ch,#drawer-hold')) continue;
      hit = true;
      if (el.hasAttribute('data-asof')) { if (!Drawers.asof) Drawers.asof = (el.getAttribute('data-asof') || el.textContent || '').replace(/\s+/g, ' ').trim() || null; el.remove(); continue; }
      const kind = el.hasAttribute('data-src') ? 'src' : 'method';
      const sec = document.createElement('section'); sec.className = 'insp-sec drawer-item';
      sec.appendChild(el);
      Drawers.lists()[kind].appendChild(sec);
    }
    if (hit) Drawers.paint();
  },
  reset() { const l = Drawers.lists(); Drawers.park(); for (const k in l) l[k].replaceChildren(); Drawers.asof = null; Drawers.paint(); },
  count: k => Drawers.lists()[k].childElementCount,
  paint() {
    const t = document.getElementById('topbar'); if (!t) return;
    for (const k of ['src', 'method']) { const b = t.querySelector(`[data-drawer-btn="${k}"]`); if (b) { b.hidden = !Drawers.count(k); b.setAttribute('aria-expanded', String(Drawers.shown === k)); } }
    const c = t.querySelector('.asof-chip');
    if (c) { c.hidden = !Drawers.asof; c.textContent = !Drawers.asof ? '' : /^as of\b/i.test(Drawers.asof) ? Drawers.asof.replace(/^as of/i, 'As of') : `As of ${Drawers.asof}`; }
  },
  toggle(k) {
    if (Drawers.shown === k) return Inspector.close();
    Inspector.open({ title: Drawers.NAMES[k], sections: [{ html: '<div data-drawer-slot></div>' }], fold: false });
    $('#inspector [data-drawer-slot]')?.appendChild(Drawers.lists()[k]);
    Drawers.shown = k; Drawers.paint();
  },
  /** put a list shown in the side panel back in its hold (the panel is about to be closed or redrawn) */
  park() {
    if (!Drawers._l) return;
    for (const k in Drawers._l) if (Drawers._l[k].parentElement !== Drawers._hold) Drawers._hold.appendChild(Drawers._l[k]);
    if (Drawers.shown) { Drawers.shown = null; Drawers.paint(); }
  },
};

/* ── Maps (Leaflet) ───────────────────────────────────────────────────────── */
const TILES = {
  // Esri Canvas tiles: key-free, dark + light, labels as a separate reference layer (CARTO free tiles now require an API key).
  dark: { url: 'https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}', ref: 'https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Reference/MapServer/tile/{z}/{y}/{x}', attr: 'Tiles &copy; Esri &mdash; Esri, HERE, Garmin, OSM contributors', maxZoom: 16 },
  light: { url: 'https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_Base/MapServer/tile/{z}/{y}/{x}', ref: 'https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_Reference/MapServer/tile/{z}/{y}/{x}', attr: 'Tiles &copy; Esri &mdash; Esri, HERE, Garmin, OSM contributors', maxZoom: 16 },
};
export const Maps = {
  create(el, { center = [41.5, -73.5], zoom = 7, minZoom = 4, maxZoom = 18 } = {}) {
    if (!window.L) throw new Error('Leaflet not loaded');
    const map = L.map(el, { center, zoom, minZoom, maxZoom: Math.min(maxZoom, 16), zoomControl: true, preferCanvas: true, attributionControl: true });
    Maps._tile(map, Theme.get()); Maps._live.add(map);
    const canvas = map._renderer = L.canvas({ padding: 0.5 });
    // Leaflet can leave one canvas redraw queued when a map is removed (a redraw run directly forgets the one already
    // queued, so removal cancels only the newer one). The queued one then runs with no canvas left and throws. Views
    // remove their map when the visitor moves on, so a redraw with no canvas does nothing.
    const redraw = canvas._redraw;
    canvas._redraw = function () { if (this._ctx) return redraw.call(this); this._redrawRequest = null; };
    // re-measure once the container has its size; a visitor who has already left the screen removed the map (no pane left to measure)
    const fit = () => { if (map._mapPane) map.invalidateSize(); };
    setTimeout(fit, 60); setTimeout(fit, 240);
    // Leaflet leaves its zoom-end timer armed when a map is removed in the middle of a zoom, and the timer then throws on the
    // missing pane. Views remove their map when the visitor moves on, so clear the flag that timer checks first.
    const remove = map.remove.bind(map);
    map.remove = () => { map._animatingZoom = false; return remove(); };
    return map;
  },
  /** Base + label tiles for a theme; a theme change swaps them on every live map (Theme.watch below). */
  _live: new Set(),
  _tile(map, theme) {
    const T = TILES[theme === 'dark' ? 'dark' : 'light'];
    if (map._pillarTiles) { for (const l of map._pillarTiles) map.removeLayer(l); }
    const base = L.tileLayer(T.url, { attribution: T.attr, maxZoom: T.maxZoom, maxNativeZoom: T.maxZoom }).addTo(map);
    const ref = L.tileLayer(T.ref, { maxZoom: T.maxZoom, maxNativeZoom: T.maxZoom, pane: 'shadowPane', opacity: .9 }).addTo(map);
    base.bringToBack(); map._pillarTiles = [base, ref]; map._pillarTheme = theme;
  },
  retheme(theme = Theme.get()) {
    for (const map of Maps._live) {
      const c = map.getContainer?.();
      if (!c || !c.isConnected) { Maps._live.delete(map); continue; }
      if (map._pillarTheme !== theme) { try { Maps._tile(map, theme); } catch (e) { console.debug(e); } }
    }
  },
  /** Add points. rows need lat/lon (or latKey/lonKey). opts: color(row)|string, radius(row)|n, popup(row)->html, onClick(row), cluster:boolean */
  points(map, rows, { latKey = 'lat', lonKey = 'lon', color = '#4c8dff', radius = 5, popup, onClick, cluster = true, opacity = .85, weight = 1, stroke = '#0a0e14', clusterZoom = 9, gridDeg } = {}) {
    const group = L.layerGroup().addTo(map);
    const valid = rows.filter(r => r[latKey] != null && r[lonKey] != null && !isNaN(r[latKey]) && !isNaN(r[lonKey]));
    const colorOf = r => typeof color === 'function' ? color(r) : color;
    const radOf = r => typeof radius === 'function' ? radius(r) : radius;
    const draw = () => {
      group.clearLayers(); const z = map.getZoom();
      if (cluster && valid.length > 600 && z < clusterZoom) {
        const g = gridDeg || (z <= 5 ? 0.6 : z <= 6 ? 0.35 : z <= 7 ? 0.2 : 0.1); const bins = new Map();
        for (const r of valid) { const k = `${Math.floor(r[latKey] / g)}:${Math.floor(r[lonKey] / g)}`; let b = bins.get(k); if (!b) { b = { n: 0, lat: 0, lon: 0, rows: [] }; bins.set(k, b); } b.n++; b.lat += r[latKey]; b.lon += r[lonKey]; if (b.rows.length < 5) b.rows.push(r); }
        for (const b of bins.values()) { const c = colorOf(b.rows[0]); const m = L.circleMarker([b.lat / b.n, b.lon / b.n], { renderer: map._renderer, radius: Math.min(26, 6 + Math.sqrt(b.n) * 1.6), color: c, weight: 1, fillColor: c, fillOpacity: .35 }); m.bindTooltip(`${b.n.toLocaleString()} items`, { direction: 'top' }); m.on('click', () => map.setView(m.getLatLng(), Math.min(map.getZoom() + 2, 14))); group.addLayer(m); }
        return;
      }
      const bounds = map.getBounds().pad(0.3);
      for (const r of valid) {
        if (valid.length > 2000 && !bounds.contains([r[latKey], r[lonKey]])) continue;
        const c = colorOf(r); const m = L.circleMarker([r[latKey], r[lonKey]], { renderer: map._renderer, radius: radOf(r), color: stroke, weight, fillColor: c, fillOpacity: opacity });
        if (popup) m.bindPopup(() => popup(r), { maxWidth: 320 });
        if (onClick) m.on('click', () => onClick(r));
        group.addLayer(m);
      }
    };
    draw(); const h = () => draw(); map.on('zoomend moveend', h);
    return { layer: group, rows: valid, redraw: draw, remove() { map.off('zoomend moveend', h); map.removeLayer(group); }, fit(pad = 0.08) { if (valid.length) map.fitBounds(L.latLngBounds(valid.map(r => [r[latKey], r[lonKey]])), { padding: [20, 20], maxZoom: 11 }); } };
  },
  marker(map, lat, lon, { color = '#2b5ea7', label, popup, size = 12 } = {}) {
    const icon = L.divIcon({ className: '', html: `<div style="width:${size}px;height:${size}px;border-radius:50%;background:${color};border:2px solid var(--sys-bg,#fff);box-shadow:0 0 0 3px ${color}55,0 2px 8px rgba(0,0,0,.35)"></div>${label ? `<div style="position:absolute;left:0;top:100%;margin-top:4px;transform:translateX(calc(-50% + ${size/2}px));white-space:nowrap;font:600 11px/1.2 Inter,system-ui,sans-serif;color:var(--sys-ink,#0f172a);background:color-mix(in srgb,var(--sys-bg,#fff) 88%,transparent);border:1px solid var(--sys-line,rgba(0,0,0,.12));border-radius:999px;padding:2px 7px;pointer-events:none">${esc(label)}</div>` : ''}`, iconSize: [size, size], iconAnchor: [size / 2, size / 2] });
    const m = L.marker([lat, lon], { icon, zIndexOffset: 1000 }).addTo(map); if (popup) m.bindPopup(popup); return m;
  },
  legend(map, items, title) { const d = L.control({ position: 'bottomright' }); d.onAdd = () => { const div = L.DomUtil.create('div', 'map-legend'); div.innerHTML = `${title ? `<div class="t">${esc(title)}</div>` : ''}${items.map(i => `<div class="li"><span class="sw" style="background:${i.color};${i.ring ? `background:transparent;border:2px solid ${i.color}` : ''}"></span>${esc(i.label)}</div>`).join('')}`; return div; }; d.addTo(map); return d; },
  overlay(map, html) { const d = L.control({ position: 'topleft' }); d.onAdd = () => { const div = L.DomUtil.create('div', 'map-overlay'); div.innerHTML = html; L.DomEvent.disableClickPropagation(div); return div; }; d.addTo(map); return d; },
  circle(map, lat, lon, meters, { color = '#4c8dff', fill = .06, dash } = {}) { return L.circle([lat, lon], { radius: meters, color, weight: 1.2, fillColor: color, fillOpacity: fill, dashArray: dash }).addTo(map); },
  geojson(map, gj, opts = {}) { return L.geoJSON(gj, Object.assign({ style: f => ({ color: opts.color || '#4c8dff', weight: 1, fillColor: opts.fill ? opts.fill(f) : (opts.color || '#4c8dff'), fillOpacity: opts.fillOpacity ?? .15 }) }, opts)).addTo(map); },
  fitPoints(map, pts, maxZoom = 10) { if (pts.length) map.fitBounds(L.latLngBounds(pts), { padding: [24, 24], maxZoom }); },
};

/* ── Charts (inline SVG, theme-aware) ─────────────────────────────────────── */
const svgWrap = (w, h, inner, cls = '') => `<svg class="chart ${cls}" viewBox="0 0 ${w} ${h}" preserveAspectRatio="none" style="height:${h}px">${inner}</svg>`;
export const Charts = {
  palette: ['#4c8dff', '#f08a3c', '#2ecc8f', '#9d7bff', '#f5b73d', '#3fd0e0', '#e05c8a', '#ff5c5c', '#8ab4ff', '#c9a0ff'],
  sparkline(values, { w = 90, h = 26, color = 'var(--accent)' } = {}) {
    const v = values.filter(x => x != null); if (v.length < 2) return ''; const max = Math.max(...v), min = Math.min(...v), rng = max - min || 1;
    const pts = v.map((y, i) => `${(i / (v.length - 1)) * w},${h - 2 - ((y - min) / rng) * (h - 4)}`).join(' ');
    return `<svg width="${w}" height="${h}" viewBox="0 0 ${w} ${h}"><polyline fill="none" stroke="${color}" stroke-width="1.5" points="${pts}"/><circle cx="${w}" cy="${h - 2 - ((v[v.length - 1] - min) / rng) * (h - 4)}" r="2" fill="${color}"/></svg>`;
  },
  /** Vertical bars. data: [{label, value, color?}] */
  bar(data, { h = 180, color = 'var(--accent)', fmt = Fmt.compact, labelEvery = 1, maxBars = 60, highlight } = {}) {
    data = data.slice(0, maxBars); const w = 600, padL = 36, padB = 26, padT = 12; const max = Math.max(1, ...data.map(d => d.value || 0)); const bw = (w - padL - 8) / data.length;
    const bars = data.map((d, i) => { const bh = ((d.value || 0) / max) * (h - padB - padT); const x = padL + i * bw; return `<rect x="${x + bw * 0.12}" y="${h - padB - bh}" width="${bw * 0.76}" height="${bh}" rx="2" fill="${d.color || (highlight && highlight(d) ? 'var(--brand-2)' : color)}"><title>${esc(d.label)}: ${fmt(d.value)}</title></rect>${i % labelEvery === 0 ? `<text x="${x + bw / 2}" y="${h - 8}" text-anchor="middle">${esc(String(d.label).slice(0, 10))}</text>` : ''}`; }).join('');
    const ticks = [0, .5, 1].map(t => `<g class="tick"><line x1="${padL}" x2="${w - 4}" y1="${h - padB - t * (h - padB - padT)}" y2="${h - padB - t * (h - padB - padT)}"/><text x="${padL - 4}" y="${h - padB - t * (h - padB - padT) + 3}" text-anchor="end">${fmt(max * t)}</text></g>`).join('');
    return svgWrap(w, h, ticks + bars);
  },
  /** Horizontal bars. data: [{label, value, color?, sub?}] */
  hbar(data, { color = 'var(--accent)', fmt = Fmt.compact, max, labelW = 150 } = {}) {
    const mx = max || Math.max(1, ...data.map(d => d.value || 0));
    return `<div class="col gap-4">${data.map(d => `<div class="row" style="gap:8px"><div class="ellipsis small text-2" style="width:${labelW}px;flex-shrink:0" title="${esc(d.label)}">${esc(d.label)}</div><div class="grow" style="height:10px;background:var(--surface-3);border-radius:3px;overflow:hidden"><div style="width:${((d.value || 0) / mx) * 100}%;height:100%;background:${d.color || color};border-radius:3px"></div></div><div class="num small" style="width:64px;text-align:right;flex-shrink:0">${fmt(d.value)}</div></div>`).join('')}</div>`;
  },
  /** Line chart. series: [{name, color, points:[[x(label|number), y]]}] — x categorical by index */
  line(series, { h = 200, fmt = Fmt.compact, xLabels, area = false } = {}) {
    const w = 600, padL = 40, padR = 26, padB = 24, padT = 10; const all = series.flatMap(s => s.points.map(p => p[1])).filter(v => v != null); const max = Math.max(1, ...all), min = Math.min(0, ...all); const n = Math.max(...series.map(s => s.points.length)); const xs = i => padL + (i / Math.max(1, n - 1)) * (w - padL - padR); const ys = v => padT + (1 - (v - min) / (max - min || 1)) * (h - padT - padB);
    const ticks = [0, .5, 1].map(t => { const v = min + t * (max - min); return `<g class="tick"><line x1="${padL}" x2="${w - padR}" y1="${ys(v)}" y2="${ys(v)}"/><text x="${padL - 5}" y="${ys(v) + 3}" text-anchor="end">${fmt(v)}</text></g>`; }).join('');
    const labels = (xLabels || series[0].points.map(p => p[0])).map((l, i) => (n <= 14 || i % Math.ceil(n / 12) === 0) ? `<text x="${xs(i)}" y="${h - 6}" text-anchor="${i === n - 1 ? 'end' : i === 0 ? 'start' : 'middle'}">${esc(String(l).slice(0, 8))}</text>` : '').join('');
    const lines = series.map((s, si) => { const c = s.color || Charts.palette[si % 10]; const pts = s.points.map((p, i) => p[1] == null ? null : `${xs(i)},${ys(p[1])}`).filter(Boolean); return `${area ? `<polygon points="${xs(0)},${ys(min)} ${pts.join(' ')} ${xs(s.points.length - 1)},${ys(min)}" fill="${c}" opacity=".12"/>` : ''}<polyline fill="none" stroke="${c}" stroke-width="2" stroke-linejoin="round" points="${pts.join(' ')}"/>${s.points.map((p, i) => p[1] == null ? '' : `<circle cx="${xs(i)}" cy="${ys(p[1])}" r="2.5" fill="${c}"><title>${esc(s.name)} · ${esc(p[0])}: ${fmt(p[1])}</title></circle>`).join('')}`; }).join('');
    return svgWrap(w, h, ticks + labels + lines);
  },
  /** Heat grid. rows: [labels], cols: [labels], values: 2D array, color scale via opacity */
  heatgrid(rows, cols, values, { fmt = v => v, color = '76,141,255', max } = {}) {
    const mx = max || Math.max(1, ...values.flat().filter(v => v != null));
    return `<div class="tbl-wrap"><table class="tbl heat"><thead><tr><th></th>${cols.map(c => `<th>${esc(c)}</th>`).join('')}</tr></thead><tbody>${rows.map((r, i) => `<tr><td class="nowrap" style="text-align:left;font-family:var(--font)">${esc(r)}</td>${cols.map((c, j) => { const v = values[i][j]; const a = v == null ? 0 : Math.min(1, v / mx); return `<td style="background:rgba(${color},${(a * 0.85).toFixed(2)});color:${a > .55 ? '#fff' : 'var(--text-2)'}" title="${esc(r)} · ${esc(c)}: ${fmt(v)}">${v == null ? '' : fmt(v)}</td>`; }).join('')}</tr>`).join('')}</tbody></table></div>`;
  },
  donut(data, { size = 120, thick = 16, fmt = Fmt.compact } = {}) {
    const tot = data.reduce((a, d) => a + (d.value || 0), 0) || 1; let acc = 0; const r = (size - thick) / 2, C = 2 * Math.PI * r;
    const segs = data.map((d, i) => { const f = (d.value || 0) / tot; const s = `<circle r="${r}" cx="${size / 2}" cy="${size / 2}" fill="none" stroke="${d.color || Charts.palette[i % 10]}" stroke-width="${thick}" stroke-dasharray="${f * C} ${C}" stroke-dashoffset="${-acc * C}" transform="rotate(-90 ${size / 2} ${size / 2})"><title>${esc(d.label)}: ${fmt(d.value)} (${Math.round(f * 100)}%)</title></circle>`; acc += f; return s; }).join('');
    return `<div class="row gap-12"><svg width="${size}" height="${size}" viewBox="0 0 ${size} ${size}">${segs}<text x="${size / 2}" y="${size / 2 + 4}" text-anchor="middle" style="font-size:13px;font-weight:600;fill:var(--text)">${fmt(tot)}</text></svg><div class="legend col gap-4">${data.map((d, i) => `<span><i style="background:${d.color || Charts.palette[i % 10]}"></i>${esc(d.label)} <span class="num dim">${Math.round(((d.value || 0) / tot) * 100)}%</span></span>`).join('')}</div></div>`;
  },
};

/* ── App shell / router ───────────────────────────────────────────────────── */
const searchIndex = [], SCREEN = 'Screen';   // the search box's tag for a screen
/* Levels (modules/registry.js LEVELS and its rules): app.html hands the tables over through App.levels. Until it does,
   every screen is a firm screen and the firm menu is drawn. */
const FIRM_LEVELS = ['team'];
const ACCESS = { table: {}, only: {}, menus: {}, names: {}, param: {}, companies: [] };
const HOME = '#/home/overview', DENIED = 'Not in this view.';
export const App = {
  modules: [], aliases: {}, current: null, view: null, params: {}, state: {}, _unmount: null, _warned: new Set(), _recent: [],
  /** The forwarding table for merged screens ('module/view' → 'module/view?params', modules/registry.js ALIASES).
      app.html hands it over, so this file never imports the registry (that would be an import cycle). */
  alias(table) { App.aliases = { ...(table || {}) }; },
  /** The level tables from modules/registry.js: { table: LEVELS, only: ONLY, menus: MENUS, names: MENU_NAMES,
      param: OWN_PARAM, companies: COMPANIES }. */
  levels(cfg) { Object.assign(ACCESS, cfg || {}); },
  /** The rule for one screen: its own key, else its module's, else firm levels only. */
  rule(mid, vid) { const t = ACCESS.table; return (vid && t[`${mid}/${vid}`]) || t[mid] || { to: FIRM_LEVELS }; },
  /** True if the role in view (or `role`) opens module mid, screen vid. */
  can(mid, vid, role = Session.role()) {
    const only = ACCESS.only[role.id];
    if (only && !only.includes(mid) && !only.includes(`${mid}/${vid}`)) return false;
    const r = App.rule(mid, vid);
    if (!(r.to || []).includes(role.level) && !(r.plus || []).includes(role.id)) return false;
    return !(r.own && role.co && ACCESS.companies.includes(mid) && mid !== role.co);
  },
  /** The address parameters a company role gets on an own-company screen (ma/pipeline?platform=pp …); else `params`. */
  ownParams(mid, vid, params = {}, role = Session.role()) {
    const r = App.rule(mid, vid); if (!r.own || !r.param || !role.co) return params;
    const f = ACCESS.param[r.param], want = f ? f(role.co) : role.co;
    return want == null || params[r.param] === want ? params : { ...params, [r.param]: want };
  },
  /** The first screen of a module the role opens (tabbed screens first). */
  firstView(m, role = Session.role()) { const ok = (m.views || []).filter(v => App.can(m.id, v.id, role)); return ok.find(v => v.menu !== false) || ok[0] || null; },
  /** Address of a screen for the role in view, own-company parameters included. */
  href(mid, vid, params = {}) { const p = App.ownParams(mid, vid, params); const q = new URLSearchParams(p).toString(); return `#/${mid}/${vid}${q ? '?' + q : ''}`; },
  /** True if the role in view opens this address (a screen it can open, with its own company's parameter if any). */
  canHref(href, role = Session.role()) {
    const h = String(href || ''); if (!h.startsWith('#/')) return true;
    const r = App.resolve(h); if (r.miss || !r.m || !r.v) return false;
    if (!App.can(r.m.id, r.v.id, role)) return false;
    const rule = App.rule(r.m.id, r.v.id);
    return !(rule.own && rule.param && role.co && r.params[rule.param] != null && App.ownParams(r.m.id, r.v.id, r.params, role) !== r.params);
  },
  /** The menu of the role in view: [{ name, items: [{ key, m, v, label, href }] }]. Firm levels: the RAIL groups
      (module flags set by modules/registry.js), filtered. Company levels: MENUS for the level, with '<co>' filled in. */
  menu(role = Session.role()) {
    const list = role.co ? ACCESS.menus[role.level] : null;
    const modItem = (m, key, label) => { const fv = App.firstView(m, role); return fv ? { key, m, v: null, label: label || m.name, href: App.href(m.id, fv.id) } : null; };
    if (list) {
      const items = list.map(raw => {
        const key = raw.replace('<co>', role.co), [mid, vid] = key.split('/');
        const m = App.modules.find(x => x.id === mid); if (!m) return null;
        if (!vid) return modItem(m, key, ACCESS.names[raw]);
        const v = m.views.find(x => x.id === vid);
        return v && App.can(mid, vid, role) ? { key, m, v, label: ACCESS.names[raw] || v.name, href: App.href(mid, vid) } : null;
      }).filter(Boolean);
      return [{ name: '', items }];
    }
    const shown = App.modules.filter(m => m.rail !== false).sort((a, b) => (a.railPos ?? 1e9) - (b.railPos ?? 1e9));
    return [...new Set(shown.map(m => m.group || 'Portfolio'))]
      .map(g => ({ name: g, items: shown.filter(m => (m.group || 'Portfolio') === g).map(m => modItem(m, m.id)).filter(Boolean) }))
      .filter(g => g.items.length);
  },
  register(m) { App.modules.push(m); (m.views || []).forEach(v => searchIndex.push({ label: v.name === m.name ? m.name : `${m.name} · ${v.name}`, kind: SCREEN, href: `#/${m.id}/${v.id}`, color: m.color })); },
  /** Modules call this to make entities searchable in ⌘K: items [{label, sub, href, kind}]. A module that tags an entry
      'View' means a screen; the search box shows one word for it. */
  index(items) { for (const i of items) if (!searchIndex.some(x => x.href === i.href && x.label === i.label)) searchIndex.push(i.kind === 'View' ? { ...i, kind: SCREEN } : i); },
  parse(hash = location.hash) { const h = String(hash).replace(/^#\/?/, ''); const [path, q] = h.split('?'); const [mod, view] = path.split('/'); const params = Object.fromEntries(new URLSearchParams(q || '')); return { mod: mod || App.modules[0]?.id, view, params }; },
  /** One resolver for every way into a screen: the address bar (route), App.go and the tour.
      Returns { m, v, params, hash, forwarded, miss }. A live address always wins. The forwarding table is read ONLY ON A
      MISS: the view id is non-empty and that module has no such view (or there is no such module), and 'module/view' is
      in the table. Then the old link's parameters are kept, the parameters named in the target are added (the old
      link's value wins if both name one), and `hash` is the address to show. Otherwise `hash` is the input untouched,
      and `miss` names an unknown module or view so route() can warn once and fall back to the first screen. */
  resolve(hash = location.hash) {
    let { mod, view, params } = App.parse(hash); let forwarded = null, miss = null;
    const find = (mo, vi) => { const m = App.modules.find(x => x.id === mo); return { m, v: (m && vi && m.views.find(x => x.id === vi)) || null }; };
    let { m, v } = find(mod, view);
    if (view && !v) {
      const [path, q] = String(App.aliases[`${mod}/${view}`] || '').split('?'); const [tm, tv] = path.split('/'); const hit = find(tm, tv);
      if (hit.v) { forwarded = `${mod}/${view}`; params = { ...Object.fromEntries(new URLSearchParams(q || '')), ...params }; ({ m, v } = hit); }
    }
    if (!m || (view && !v)) miss = `${mod}/${view || ''}`;
    m = m || App.modules[0]; v = v || m?.views.find(x => x.id === view) || m?.views[0];   // the fallback is the one the router always had
    const qs = forwarded ? new URLSearchParams(params).toString() : '';
    return { m, v, params, forwarded, miss, hash: forwarded ? `#/${m.id}/${v.id}${qs ? '?' + qs : ''}` : String(hash) };
  },
  go(mod, view, params) { const q = params ? '?' + new URLSearchParams(params).toString() : ''; location.hash = App.resolve(`#/${mod}/${view || ''}${q}`).hash; },
  async route() {
    if (!Session.catalog()) await Session.ready();   // the first route waits for the role list (Session.role() is then final)
    const role = Session.role();
    App._at = location.hash;   // the address this route draws (Back and Forward compare against it: start below)
    let r = App.resolve();
    if (!r.m) return;
    // a merged screen's old address: show the new one in its place (replace, not push, so Back returns to where the visitor was)
    if (r.forwarded) history.replaceState(history.state, '', r.hash);
    else if (r.miss && !App._warned.has(r.miss)) { App._warned.add(r.miss); console.warn(`Pillar GTM: no screen at #/${r.miss}; showing #/${r.m.id}/${r.v.id} instead.`); }
    // an address with no screen named opens the module's first screen this role has
    if (!App.parse().view) { const fv = App.firstView(r.m, role); if (fv) r = { ...r, v: fv }; }
    const quiet = App._quiet; App._quiet = false;
    if (!App.can(r.m.id, r.v.id, role)) {
      // a screen this level does not have: the role's home, with one line (none after a "Viewing as" change)
      if (!quiet) UI.toast(DENIED, 4000, 'denied');
      history.replaceState(history.state, '', HOME);
      r = App.resolve(HOME);
    } else {
      const own = App.ownParams(r.m.id, r.v.id, r.params, role);
      if (own !== r.params) { r = { ...r, params: own }; history.replaceState(history.state, '', App.href(r.m.id, r.v.id, own)); }
    }
    const { m, v, params } = r;
    App._at = location.hash;
    if (App._unmount) { try { App._unmount(); } catch { } App._unmount = null; }
    App.current = m; App.view = v; App.params = params; Inspector.close(); Drawers.reset();
    App._recent = [`${m.id}/${v.id}`, ...App._recent.filter(k => k !== `${m.id}/${v.id}`)].slice(0, 12);
    document.documentElement.style.setProperty('--mc', m.color);
    // the module accent drives .sys-card[data-co] bars, .sys-chip--soft, .sys-note--co and the current view tab (system.css §3)
    const main = $('#main'); if (main) { main.dataset.co = m.id; main.style.setProperty('--co', m.color); }
    App.renderRail(); App.renderTop();
    const content = $('#content'); content.className = v.flush ? 'flush' : ''; content.scrollTop = 0; content.innerHTML = UI.loading(`Loading ${m.name} · ${v.name}`);
    const ctx = { el: content, module: m, view: v, params, data: Data, ui: UI, maps: Maps, charts: Charts, fmt: Fmt, inspector: Inspector, app: App, esc, $, $$ };
    try { const un = await v.render(ctx); if (typeof un === 'function') App._unmount = un; }
    catch (e) { console.error(e); content.innerHTML = `<div class="empty">This screen failed to load.<br><span class="mono small">${esc(e.message)}</span></div>`; }
    if (App.current === m && App.view === v) Drawers.collect(content);
    document.title = `${v.name === m.name ? m.name : `${m.name} · ${v.name}`} · Pillar GTM`;
  },
  renderRail() {
    const nav = $('#rail .rail-nav'); if (!nav) return;
    // drawn at every route and every "Viewing as" change from the role's menu (App.menu: the registry's RAIL for the firm,
    // MENUS for a company level), filtered by LEVELS. App.modules keeps its order. A module that is open but not on the
    // menu is drawn as one more item under a rule, with no heading (app.css .rail-group--open)
    const role = Session.role(), groups = App.menu(role), items = groups.flatMap(g => g.items);
    let act = items.find(i => i.v && i.m === App.current && i.v === App.view) || items.find(i => !i.v && i.m === App.current) || null;
    if (!act && App.current && App.view) { act = { key: App.current.id, m: App.current, v: null, label: App.current.name, href: App.href(App.current.id, App.view.id, App.params) }; groups.push({ name: '', off: true, items: [act] }); }
    App._railAct = act ? act.key : '';
    const refocus = App._railKey && nav.contains(document.activeElement);   // keyboard user on the rail: keep focus there after the re-render
    const item = i => `<a class="rail-item${i === act ? ' active' : ''}" href="${esc(i.href)}" data-co="" style="--co:${i.m.color};--mc:${i.m.color}" data-k="${esc(i.key)}" data-mod="${esc(i.m.id)}"${i === act ? ' aria-current="page"' : ''}><span class="sys-dot" aria-hidden="true"></span><span class="ellipsis">${esc(i.label)}</span></a>`;
    // a group that holds one item of its own name ("Home") needs no heading
    const head = g => g.name && !g.off && !(g.items.length === 1 && g.items[0].label === g.name);
    nav.innerHTML = groups.map(g => `<div class="rail-group${g.off ? ' rail-group--open' : ''}">${head(g) ? `<div class="sys-card-label rail-section">${esc(g.name)}</div>` : ''}${g.items.map(item).join('')}</div>`).join('');
    const open = h => { location.hash = App.resolve(h).hash; };
    $$('.rail-item', nav).forEach(el => { el.onclick = e => { if (e.metaKey || e.ctrlKey || e.shiftKey || e.button) return; e.preventDefault(); open(el.getAttribute('href')); }; el.onkeydown = e => { if (e.key === ' ') { e.preventDefault(); open(el.getAttribute('href')); } }; });
    if (refocus) $(`.rail-item[data-k="${CSS.escape(App._railKey)}"]`, nav)?.focus({ preventScroll: true });
    // a short window: keep the current item in view
    const cur = $('.rail-item.active', nav); if (cur && nav.scrollHeight > nav.clientHeight + 4) { const a = cur.getBoundingClientRect(), b = nav.getBoundingClientRect(); if (a.top < b.top || a.bottom > b.bottom) nav.scrollTop += a.top - b.top - (b.height - a.height) / 2; }
    // the menu foot's "All pages" (every page and screen) is for the firm levels only
    const all = $('#rail .rail-foot a[href]'); if (all) all.hidden = !!role.co;
    // phone: the same menu as one native picker (app.css shows it at 900px and narrower). Headed groups are optgroups,
    // the open module off the menu is one more option, and the firm's "All pages" comes last.
    const pick = $('#rail-pick'); if (!pick) return;
    const opt = i => `<option value="${esc(i.key)}" data-hash="${esc(i.href)}"${i === act ? ' selected' : ''}>${esc(i.label)}</option>`;
    pick.innerHTML = groups.map(g => head(g) ? `<optgroup label="${esc(g.name)}">${g.items.map(opt).join('')}</optgroup>` : g.items.map(opt).join('')).join('')
      + (all && !role.co ? `<option value="" data-href="${esc(all.getAttribute('href'))}">${esc(all.textContent.trim())}</option>` : '');
    pick.value = App._railAct;
  },
  renderTop() {
    const m = App.current, v = App.view; const t = $('#topbar');
    // the tab names the screen (the module is named once, in the menu). Tabs are a filtered and sorted COPY of m.views
    // (never the array itself): a screen the level cannot open is left out; a screen flagged menu:false keeps its address
    // and shows its tab only while it is open; m.tabOrder puts the ids it lists first and the rest keep their place after
    const ord = m.tabOrder || [], pos = x => { const i = ord.indexOf(x.id); return i < 0 ? ord.length : i; };
    const shown = m.views.filter(x => (x.menu !== false || x === v) && (x === v || App.can(m.id, x.id))).sort((a, b) => pos(a) - pos(b));
    $('.view-tabs', t).innerHTML = shown.map(x => `<a class="view-tab" href="${esc(x === v ? App.href(m.id, x.id, App.params) : App.href(m.id, x.id))}" data-v="${x.id}"${x === v ? ' aria-current="page"' : ''}>${esc(x.name)}${x.badge ? `<span class="sys-kbd n">${esc(x.badge)}</span>` : ''}</a>`).join('');
    $('.view-tabs', t).classList.toggle('view-tabs--one', shown.length < 2);   // one screen: the title already names it, so no tab is drawn
    $$('.view-tab', t).forEach(b => b.onclick = e => { if (e.metaKey || e.ctrlKey || e.shiftKey || e.button) return; e.preventDefault(); if (b.dataset.v !== App.view?.id) location.hash = b.getAttribute('href'); });
    const cur = $('.view-tab[aria-current]', t), tabs = $('.view-tabs', t); if (cur && tabs.scrollWidth > tabs.clientWidth) { const a = cur.getBoundingClientRect(), b = tabs.getBoundingClientRect(); if (a.left < b.left || a.right > b.right - 24) tabs.scrollLeft += a.left - b.left - 24; }
    Drawers.paint();
  },
  palette() {
    let el = $('#palette'); if (el) return el.remove();
    el = document.createElement('div'); el.id = 'palette'; el.setAttribute('role', 'dialog'); el.setAttribute('aria-modal', 'true'); el.setAttribute('aria-label', 'Search'); el.innerHTML = `<div class="sys-card pal"><div class="pal-in">${ICON.search}<input class="pal-input" placeholder="Search" aria-label="Search screens, companies and records" autofocus><span class="sys-kbd">Esc</span></div><div class="pal-list" role="listbox"></div></div>`; document.body.appendChild(el);
    const inp = $('input', el), list = $('.pal-list', el); let items = [], active = 0;
    const role = Session.role();
    // the empty box: six screens at most, for the level in view: the ones opened last, then the menu's
    const screens = () => {
      const seen = new Set(), out = [];
      const add = (k, href, label, color) => { if (out.length >= 6 || seen.has(k)) return; seen.add(k); out.push({ label, href, kind: SCREEN, color }); };
      for (const k of App._recent) { const [mid, vid] = k.split('/'); const m = App.modules.find(x => x.id === mid), v = m?.views.find(x => x.id === vid); if (m && v && App.can(mid, vid, role)) add(k, App.href(mid, vid), v.name === m.name ? m.name : `${m.name} · ${v.name}`, m.color); }
      for (const i of App.menu(role).flatMap(g => g.items)) { const v = i.v || App.firstView(i.m, role); if (v) add(`${i.m.id}/${v.id}`, i.href, i.label, i.m.color); }
      return out;
    };
    const draw = () => {
      const q = inp.value.trim().toLowerCase();
      items = q ? searchIndex.filter(i => (i.label + ' ' + (i.sub || '')).toLowerCase().includes(q) && App.canHref(i.href, role)).slice(0, 40) : screens();
      active = 0;
      const tag = new Set(items.map(i => i.kind || '')).size > 1;   // the kind is shown only when the results mix kinds
      list.innerHTML = items.map((i, k) => `<div class="pal-item ${k === 0 ? 'active' : ''}" role="option" aria-selected="${k === 0}" data-h="${esc(i.href)}">${tag ? `<span class="sys-card-label k"><span class="sys-dot" style="--co:${i.color || 'var(--sys-mute-2)'}" aria-hidden="true"></span>${esc(i.kind || '')}</span>` : `<span class="sys-dot" style="--co:${i.color || 'var(--sys-mute-2)'}" aria-hidden="true"></span>`}<span class="ellipsis">${esc(i.label)}</span>${i.sub ? `<span class="s ellipsis">${esc(i.sub)}</span>` : ''}</div>`).join('') || `<div class="empty">No matches</div>`;
      $$('.pal-item', list).forEach(x => x.onclick = () => { location.hash = x.dataset.h; el.remove(); });
    };
    inp.oninput = draw; draw(); inp.focus();
    inp.onkeydown = e => { if (e.key === 'Escape') el.remove(); if (e.key === 'ArrowDown') { active = Math.min(items.length - 1, active + 1); } if (e.key === 'ArrowUp') { active = Math.max(0, active - 1); } if (e.key === 'Enter' && items[active]) { location.hash = items[active].href; el.remove(); } $$('.pal-item', list).forEach((x, k) => { x.classList.toggle('active', k === active); x.setAttribute('aria-selected', String(k === active)); if (k === active) x.scrollIntoView({ block: 'nearest' }); }); };
    el.onclick = e => { if (e.target === el) el.remove(); };
  },
  start() {
    window.addEventListener('hashchange', () => { if (location.hash !== App._at) App.route(); });
    // Back and Forward: a step between two entries whose ?role= differs (a "Viewing as" change sits between them) fires
    // popstate and often no hashchange. The address wins, as on a first load: its role is put back in view (that change
    // redraws the screen), else a screen that differs from the one drawn is routed. One route per step.
    window.addEventListener('popstate', () => setTimeout(() => {
      const want = new URLSearchParams(location.search).get('role');
      if (want && want !== Session.role().id && Session.setRole(want)) return;
      if (location.hash !== App._at) App.route();
    }, 0));
    document.addEventListener('keydown', e => { if ((e.metaKey || e.ctrlKey) && e.key.toLowerCase() === 'k') { e.preventDefault(); App.palette(); } if (e.key === 'Escape' && !(e.target.closest && e.target.closest('.ch'))) { if ($('#palette')) $('#palette').remove(); else Inspector.close(); } });
    // keep keyboard focus on the chosen rail item when the rail re-renders after a route change
    $('#rail .rail-nav')?.addEventListener('focusin', e => { const it = e.target.closest('.rail-item'); App._railKey = it ? it.dataset.k : null; });
    $('#search-btn').onclick = App.palette;
    // Sources and Method: the two header controls open their lists in the side panel; marks added after the render
    // (a table filled later, a panel drawn on a click) are collected as they land
    $$('#topbar [data-drawer-btn]').forEach(b => { b.onclick = () => Drawers.toggle(b.dataset.drawerBtn); });
    const content = $('#content');
    if (content && typeof MutationObserver !== 'undefined') {
      let raf = 0;
      new MutationObserver(muts => {
        if (raf || !muts.some(mu => [...mu.addedNodes].some(n => n.nodeType === 1 && (n.matches('[data-src],[data-method],[data-asof]') || n.querySelector('[data-src],[data-method],[data-asof]'))))) return;
        raf = requestAnimationFrame(() => { raf = 0; Drawers.collect(content); });
      }).observe(content, { childList: true, subtree: true });
    }
    // phone menu: one native picker (renderRail fills it); the option carrying a link leaves the portal, the rest open a
    // screen. A choice made by touch, by mouse or in the open list opens at once. An arrow key or a typed letter on the
    // closed picker changes it one item at a time (Windows, Linux): that is a walk through the list, so it waits for
    // Enter, and Esc or leaving the picker puts it back. Walking never opens every item on the way or leaves the portal.
    const pick = $('#rail-pick');
    if (pick) {
      let walking = 0, pending = false;
      const here = () => { pending = false; pick.value = App._railAct || ''; };
      const open = () => { pending = false; const o = pick.selectedOptions[0], to = o?.dataset.href; if (to) { here(); location.href = to; } else if (o?.dataset.hash && pick.value !== App._railAct) location.hash = App.resolve(o.dataset.hash).hash; };
      pick.onchange = () => { if (walking) pending = true; else open(); };   // a change inside a keystroke is a walk
      pick.onkeydown = e => {
        clearTimeout(walking); walking = 0;
        if (e.key === 'Enter') { if (pending) { e.preventDefault(); open(); } }
        else if (e.key === 'Escape') here();
        else if (e.key !== 'Tab') walking = setTimeout(() => { walking = 0; }, 80);
      };
      pick.onblur = () => { if (pending) here(); };
    }
    // theme: one preference shared with every page (Theme above); its button is the frame's, in the top bar
    Theme.apply(Theme.get());
    Theme.watch(t => Maps.retheme(t));
    const sb = $('#search-btn .sys-kbd'); if (sb && !/mac|iphone|ipad/i.test(navigator.platform || navigator.userAgent)) sb.textContent = 'Ctrl K';
    // the first route waits for the role list; after that a "Viewing as" change redraws the menu, the tabs and the screen
    // (a screen the new level does not have goes to its home, with no notice: the visitor chose the change)
    Session.ready().then(() => {
      Session.onChange((role, what) => { if (what === 'role') { App._quiet = true; App.route(); } });
      App.route();
    });
  },
};
// Guard: assets/components.js imports ./core.js?v=20261217e without the ?v= stamp, which creates a second module instance; keep the first (the one index.html registers modules on).
window.Pillar = window.Pillar || { Data, Fmt, UI, Maps, Charts, App, Inspector, Theme };
