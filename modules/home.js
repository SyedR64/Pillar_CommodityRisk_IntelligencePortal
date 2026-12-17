/* Home: what changed, who to call, and one place to ask. */
import { Store, dayName, dateRange, pctText, priceLabel } from '../assets/store.js?v=20261217i';
import { Session } from '../assets/session.js?v=20261217i';
import { Pipeline } from '../assets/pipeline.js?v=20261217i';
import { Ask } from '../assets/ask.js?v=20261217i';
import { ago } from './signals.js?v=20261217i';
import { openLead, leadColumns, stage, place } from './lead.js?v=20261217i';

/** How many leads a rule lands on; where it only bites on sales into that market, say so. */
const touched = r => { const L = Store.find({ rule: r.id }), n = L.filter(l => l.rules.some(x => x[0] === r.id && x[1] === 'direct')).length; return n ? `${n} leads` : `${L.length} leads, if they sell into the ${r.where.replace('European Union', 'EU')}`; };
/** The newest five, one per firm. */
const latest = () => Store.signals.filter((s, i, a) => a.findIndex(x => x.co === s.co) === i).slice(0, 5);
async function render({ el, ui, esc, $, $$, app }) {
  await Store.ready();
  const role = Session.role(), c = Store.counts(), leads = Store.find(role.find), countries = new Set(Store.leads.map(l => l.country).filter(Boolean)).size;
  const rule = Store.rules.filter(r => r.days > 0 && r.status !== 'Watch').sort((a, b) => a.days - b.days), ev = Store.events.filter(e => e.days >= 0);
  const [mk, mp] = Object.entries(Store.prices).sort((a, b) => Math.abs(b[1].chg3) - Math.abs(a[1].chg3))[0];
  const flag = [
    ...rule.slice(0, 2).map(r => ({ when: `${r.days} days`, st: 'warn', t: r.name, s: `${dayName(r.date)} · ${touched(r)}`, href: '#/reasons/rules' })),
    { when: pctText(mp.chg3), st: mp.chg3 < 0 ? 'bad' : 'good', t: `${priceLabel(mk)} in three months`, s: 'The largest move of the metals and coffees we track', href: '#/reasons/prices' },
    { when: `${ev[0].days} days`, st: 'info', t: ev[0].name, s: `${ev[0].city}, ${dateRange(ev[0].start, ev[0].end)}`, href: `#/reasons/events?id=${ev[0].id}` },
  ];
  el.innerHTML = `<div class="hm">
  <section class="sys-command" data-sys-theme="dark">
    <div class="sys-command-head"><h1 class="sys-display">Every import is a price risk. Someone should call.</h1>
      <p class="sys-command-lead">${Store.leads.length.toLocaleString('en-US')} firms that buy or trade metals or coffee, in ${countries} countries, from public trade records.</p></div>
    <div class="sys-command-ask"><form class="sys-askbox" id="hm-ask"><input type="text" aria-label="Ask a question" placeholder="${esc(role.question || 'Ask')}" autocomplete="off"><button class="sys-btn sys-btn--primary" type="submit">Ask</button></form>
      <div class="sys-prompts">${(role.prompts || []).map(p => `<button type="button" class="sys-chip" data-q="${esc(p)}">${esc(p)}</button>`).join('')}</div></div>
    <div class="sys-command-grid">
      <div class="sys-figs">${[['Hot', 'Buying now, with a reason to call'], ['Warm', 'Buying now'], ['Cold', 'Bought before, or a lookalike']].map(([s, t]) => `<a class="sys-fig" href="#/leads/list?stage=${s}" style="text-decoration:none"><span class="sys-fig-label">${s}</span><span class="sys-fig-value">${c[s].toLocaleString('en-US')}</span><span class="sys-fig-sub">${t}</span></a>`).join('')}</div>
      <div class="sys-attn"><h2 class="sys-attn-title">Reasons to call</h2><ol class="sys-attn-list">${flag.map(f => `<li class="sys-attn-row"><span class="sys-attn-when" data-st="${f.st}">${esc(f.when)}</span><div class="sys-attn-main"><a class="sys-attn-open" href="${f.href}">${esc(f.t)}</a><p class="sys-attn-sub">${esc(f.s)}</p></div></li>`).join('')}</ol></div>
    </div>
  </section>
  <section><div class="sys-sec-head" style="display:flex;justify-content:space-between;align-items:baseline;gap:16px;margin-bottom:6px"><h2 class="pl-h">What just happened</h2><a class="sys-link" href="#/leads/new">All ${Store.signals.length.toLocaleString('en-US')} new signals</a></div>${latest().map(s => `<div class="sg"><span class="w">${ago(s.date)}</span><button type="button" class="n" data-sg="${esc(s.co)}"><b>${esc(s.name)}</b><span>${esc(s.what)}</span></button>${Pipeline.has(s.co) ? '<a class="sys-btn sys-btn--ghost sys-btn--sm" href="#/outreach/board">On the board</a>' : `<button type="button" class="sys-btn sys-btn--secondary sys-btn--sm" data-add="${esc(s.co)}">Add to pipeline</button>`}</div>`).join('')}</section>
  <section><div class="sys-sec-head" style="display:flex;justify-content:space-between;align-items:baseline;gap:16px;margin-bottom:14px"><h2 class="pl-h">${esc(role.head)}</h2><a class="sys-link" href="#/leads/list?${new URLSearchParams(role.find)}">All ${leads.length.toLocaleString('en-US')}</a></div><div id="hm-t"></div></section>
  </div>`;
  ui.table($('#hm-t', el), { columns: leadColumns, rows: leads.slice(0, 8), pageSize: 8, onRow: openLead });
  $('#hm-ask', el).onsubmit = e => { e.preventDefault(); const v = $('#hm-ask input', el).value.trim(); Ask.open(v || role.question); };
  $$('[data-sg]', el).forEach(b => { b.onclick = () => openLead(Store.byId.get(b.dataset.sg)); });
  $$('[data-add]', el).forEach(b => { b.onclick = () => { Pipeline.add(b.dataset.add); ui.toast(`${Store.byId.get(b.dataset.add).name} added. Email first.`); b.textContent = 'On the board'; b.onclick = () => { location.hash = '#/outreach/board'; }; }; });
  $$('[data-q]', el).forEach(b => { b.onclick = () => Ask.open(b.dataset.q); });
  ui.addMethod('<h4 class="sys-card-label">Hot, warm and cold</h4><p class="pl-p">Warm firms imported in the last three months of the record. Hot firms did too, and have a dated reason: a first import, a rule about to start, or a price move of 15% or more. Cold firms imported before, or are on a public record as being in the trade.</p>');
}
export default { id: 'home', name: 'Home', color: '#005836', group: 'Home', views: [{ id: 'overview', name: 'Home', render }] };
