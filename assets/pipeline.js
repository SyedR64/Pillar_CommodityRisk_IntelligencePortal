/* The outreach board: kept in this browser only. A CRM stays the record; this hands it clean rows and reads its export back. */
import { Store } from './store.js?v=20261217k';
import { STEPS, drafts, asText } from './drafts.js?v=20261217k';
const KEY = 'pillar-pipeline', CRM = 'pillar-crm';
export const COLS = [...STEPS.map(s => ({ id: s.id, name: s.name })), { id: 'talking', name: 'Talking' }, { id: 'closed', name: 'Not now' }];
const get = (k, d) => { try { return JSON.parse(localStorage.getItem(k)) ?? d; } catch { return d; } };
const put = (k, v) => { try { localStorage.setItem(k, JSON.stringify(v)); } catch { /* private mode */ } };
const iso = d => `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`;
/** Working days only: a step that lands on a weekend moves to Monday. */
const due = n => { const d = new Date(); d.setDate(d.getDate() + n); if (d.getDay() === 6) d.setDate(d.getDate() + 2); if (d.getDay() === 0) d.setDate(d.getDate() + 1); return iso(d); };
const norm = s => String(s || '').toUpperCase().replace(/&/g, ' AND ').replace(/\b(LTD|LIMITED|PLC|LLP|LLC|INC|INCORPORATED|CORP|CORPORATION|CO|COMPANY|PTE|GMBH|BV|SA|THE)\b/g, ' ').replace(/[^A-Z0-9]+/g, '');
export const Pipeline = {
  all: () => Object.entries(get(KEY, {})).map(([id, x]) => ({ ...x, id, lead: Store.byId.get(id) })).filter(x => x.lead),
  has: id => !!get(KEY, {})[id],
  add(ids) { const p = get(KEY, {}); let n = 0; for (const id of [].concat(ids)) if (!p[id]) { p[id] = { col: 'email', due: due(STEPS[0].day), added: iso(new Date()) }; n++; } put(KEY, p); return n; },
  move(id, col) { const p = get(KEY, {}); if (!p[id]) return; const i = STEPS.findIndex(s => s.id === col); p[id] = { ...p[id], col, due: i < 0 ? '' : due(i ? STEPS[i].day - STEPS[i - 1].day : STEPS[0].day) }; put(KEY, p); },
  next(id) { const x = get(KEY, {})[id]; const i = COLS.findIndex(c => c.id === x?.col); if (i >= 0 && i < COLS.length - 2) Pipeline.move(id, COLS[i + 1].id); },
  remove(id) { const p = get(KEY, {}); delete p[id]; put(KEY, p); },
  clear() { put(KEY, {}); },
  /** Rows for a CRM import: plain column names that HubSpot, Salesforce and Pipedrive all let you map. */
  rows(leads) {
    return leads.map(l => { const x = get(KEY, {})[l.id], d = asText(l), col = x && COLS.find(c => c.id === x.col);
      return { 'Company name': l.name, City: l.city, Region: l.region, Country: l.country, Address: l.addr || '', Commodity: l.com, 'Company type': l.kind, 'Lead status': l.stage, Signal: Store.reason(l), Score: l.score, 'Next step': col ? col.name : 'Email', 'Next step date': x ? x.due : '', 'Email draft': d.email, 'Lead source': { uk: 'UK importer register', ca: 'Canadian Importers Database', us: 'US bills of lading', fda: 'US food importer list', sba: 'US small business loans', epa: 'EPA penalty orders', sg: 'Singapore company register', sig: l.sig?.[0].source }[l.src], 'Record ID': l.id }; });
  },
  /** Read a CRM export and note which leads are in it already. Nothing leaves the browser. Returns { rows, matched }. */
  readCRM(text) {
    const rows = parseCSV(text), head = rows.shift() || [], i = Math.max(0, head.findIndex(h => /company|account|organi[sz]ation|^name$/i.test(h)));
    const mine = rows.map(r => norm(r[i])).filter(Boolean), names = new Set(mine), leads = Store.leads.filter(l => names.has(norm(l.name))), known = new Set(leads.map(l => norm(l.name)));
    const hit = leads.map(l => l.id), matched = mine.filter(n => known.has(n)).length;   // counted in the CRM's own companies, not in leads
    put(CRM, { when: iso(new Date()), rows: rows.length, ids: hit, matched }); return { rows: rows.length, matched, column: head[i] };
  },
  crm: () => get(CRM, null), inCRM: id => !!get(CRM, null)?.ids.includes(id), forgetCRM() { try { localStorage.removeItem(CRM); } catch { /* private mode */ } },
};
function parseCSV(t) { const out = [[]]; let cell = '', q = false; for (let i = 0; i < t.length; i++) { const c = t[i]; if (q) { if (c === '"') { if (t[i + 1] === '"') { cell += '"'; i++; } else q = false; } else cell += c; } else if (c === '"') q = true; else if (c === ',') { out.at(-1).push(cell); cell = ''; } else if (c === '\n') { out.at(-1).push(cell.replace(/\r$/, '')); cell = ''; out.push([]); } else cell += c; } out.at(-1).push(cell); return out.filter(r => r.some(x => x !== '')); }
export { drafts };
