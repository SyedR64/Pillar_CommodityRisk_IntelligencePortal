/* New signals: dated public events that name a company, newest first, each one a click away from the outreach board. */
import { Store, COMMODITIES, KINDS, dayName, daysTo } from '../assets/store.js?v=20261217h';
import { Pipeline } from '../assets/pipeline.js?v=20261217h';
import { openLead } from './lead.js?v=20261217h';

export const ago = iso => { const n = -daysTo(iso); return n <= 0 ? 'Today' : n === 1 ? 'Yesterday' : n < 14 ? `${n} days ago` : dayName(iso, false); };
export async function newSignals({ el, ui, esc, $, $$, params }) {
  await Store.ready(); const S = Store.signals; ui.setAsOf(dayName(Store.signalsChecked));
  const by = {}; S.forEach(s => { (by[s.source] ||= []).push(s); });
  Object.entries(by).sort((a, b) => b[1].length - a[1].length).slice(0, 14).forEach(([n, x]) => ui.addSource(`<h4 class="sys-card-label">${esc(n)}</h4><p class="pl-p">${x.length} ${x.length === 1 ? 'event' : 'events'}, newest ${dayName(x[0].date)}</p>`));
  ui.addMethod('<h4 class="sys-card-label">What counts as a signal</h4><p class="pl-p">A public record or announcement that names a company, has a date, and involves a metal or coffee. It shows a likely need to buy, not a purchase, so these firms are kept apart from the import list until you add them.</p>');
  el.innerHTML = `<div class="pl-col">${ui.pageHead({ title: 'New signals', sub: 'Who did something with metal or coffee, and when. Add them to the pipeline while it is fresh.', actions: '<button type="button" class="sys-btn sys-btn--primary sys-btn--sm" id="sg-all"></button>' })}<div id="sg-f"></div><div id="sg-l"></div></div>`;
  let rows = [], show = 40;
  const paint = () => {
    const fresh = [...new Set(rows.filter(s => -daysTo(s.date) <= 7).map(s => s.co))].filter(id => !Pipeline.has(id)), b = $('#sg-all', el);
    b.textContent = fresh.length ? `Add ${fresh.length} from the last 7 days` : 'Open the board'; b.onclick = () => { if (!fresh.length) { location.hash = '#/outreach/board'; return; } const n = Pipeline.add(fresh); ui.toast(`${n} added to the board. Email first.`); paint(); };
    $('#sg-l', el).innerHTML = rows.slice(0, show).map(s => `<div class="sg"><span class="w">${ago(s.date)}</span><button type="button" class="n" data-o="${esc(s.id)}"><b>${esc(s.name)}</b><span>${esc(s.what)}</span><small>${esc([s.com, KINDS[s.kind], [s.city, s.country].filter(Boolean).join(', '), s.source].filter(Boolean).join(' · '))}${s.lead ? ' · <strong>Already on the import list</strong>' : ''}</small></button>${Pipeline.has(s.co) ? '<a class="sys-btn sys-btn--ghost sys-btn--sm" href="#/outreach/board">On the board</a>' : `<button type="button" class="sys-btn sys-btn--secondary sys-btn--sm" data-a="${esc(s.co)}">Add to pipeline</button>`}</div>`).join('') + (rows.length > show ? `<div style="padding-top:18px"><button type="button" class="sys-btn sys-btn--secondary sys-btn--sm" id="sg-m">Show ${Math.min(40, rows.length - show)} more</button></div>` : '') || ui.empty('No signal fits.');
    $$('[data-o]', el).forEach(x => { x.onclick = () => openLead(Store.byId.get(S.find(s => s.id === x.dataset.o).co)); });
    $$('[data-a]', el).forEach(x => { x.onclick = () => { Pipeline.add(x.dataset.a); ui.toast(`${Store.byId.get(x.dataset.a).name} added. Email first.`); paint(); }; });
    const m = $('#sg-m', el); if (m) m.onclick = () => { show += 40; paint(); };
  };
  const when = { 'Last 2 days': 2, 'Last 7 days': 7, 'Last 30 days': 30 };
  const run = s => { const q = (s.q || '').trim().toLowerCase(); show = 40; rows = S.filter(x => (!s.com || x.com === s.com) && (!s.kind || KINDS[x.kind] === s.kind) && (!s.country || x.country === s.country) && (!s.when || -daysTo(x.date) <= when[s.when]) && (!q || `${x.name} ${x.what} ${x.city}`.toLowerCase().includes(q))); f.setCount(`${rows.length.toLocaleString('en-US')} ${rows.length === 1 ? 'signal' : 'signals'}`); paint(); };
  const f = ui.filters($('#sg-f', el), [{ key: 'q', label: 'Search company or event', type: 'search', value: params.q }, { key: 'when', label: 'When', options: Object.keys(when), value: params.when }, { key: 'com', label: 'Commodity', options: COMMODITIES, value: params.com },
    { key: 'kind', label: 'Type', options: [...new Set(S.map(x => KINDS[x.kind]))].sort(), value: params.kind }, { key: 'country', label: 'Country', options: [...new Set(S.map(x => x.country).filter(Boolean))].sort(), value: params.country }], run);
  run(f.state);
}
