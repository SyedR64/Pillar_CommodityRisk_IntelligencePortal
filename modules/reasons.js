/* Reasons to call: prices that moved, rules with a date, and rooms where the buyers gather. */
import { Store, dayName, dateRange, pctText, priceLabel, priceText, monthName, COMMODITIES } from '../assets/store.js?v=20261217i';
import { openLead, leadColumns, move, copy } from './lead.js?v=20261217i';
const COM = { Aluminum: 'Aluminum', Copper: 'Copper', Nickel: 'Nickel', Zinc: 'Zinc', Lead: 'Lead', Tin: 'Tin', 'Coffee, arabica': 'Coffee', 'Coffee, robusta': 'Coffee', Gold: 'Precious metals', Silver: 'Precious metals', Platinum: 'Precious metals', 'Iron ore': 'Steel' };

async function prices({ el, ui, esc, $, $$, charts, inspector }) {
  await Store.ready(); ui.setAsOf('November 2026');
  ui.addSource('<h4 class="sys-card-label">World Bank commodity prices</h4><p class="pl-p"><a class="sys-link" href="https://www.worldbank.org/en/research/commodity-markets" target="_blank" rel="noopener">Monthly averages</a>, November 2026.</p>');
  ui.addSource(`<h4 class="sys-card-label">Steel indexes</h4><p class="pl-p">${Object.values(Store.prices).filter(p => p.by).map(p => `<a class="sys-link" href="${esc(p.url)}" target="_blank" rel="noopener">${esc(p.by)}</a>, ${monthName(p.month)}`).join('. ')}.</p>`);
  ui.addMethod('<h4 class="sys-card-label">Steel</h4><p class="pl-p" style="margin-bottom:14px">Steel is an index: it shows how far prices moved, not a price per ton. Firms get the index for their own country. The newest months are first estimates and can be revised.</p><h4 class="sys-card-label">What is missing</h4><p class="pl-p">There is no free monthly series for lithium, cobalt, palladium, rhodium or steel scrap, so those leads carry no price move. Iron ore is shown for context only.</p><h4 class="sys-card-label" style="margin-top:14px">Yearly swing</h4><p class="pl-p">How much the monthly price has varied over the last year, scaled to twelve months.</p>');
  const P = Object.entries(Store.prices).sort((a, b) => a[1].chg3 - b[1].chg3);
  el.innerHTML = `<div class="pl-col">${ui.pageHead({ title: 'Prices', sub: 'A buyer with stock on the water feels these moves first.' })}
  <div class="px">${P.map(([k, p]) => `<button type="button" class="sys-card" data-k="${esc(k)}"><span class="row1"><b>${esc(priceLabel(k))}</b>${move(p.chg3)}</span>${charts.sparkline(p.series.slice(-25), { w: 240, h: 46, color: p.chg3 < 0 ? 'var(--sys-bad)' : 'var(--sys-good)' })}<span class="sub">${esc(priceText(p))}<br>${pctText(p.chg12)} in a year, ${Math.round(p.vol12 * 100)}% yearly swing</span></button>`).join('')}</div>
  <section class="sys-card" id="cost"></section></div>`;
  $$('[data-k]', el).forEach(b => { b.onclick = () => { if (Store.prices[b.dataset.k].unit === 'index') { location.hash = `#/leads/list?com=Steel&country=${encodeURIComponent(b.dataset.k === 'Steel, UK' ? 'United Kingdom' : 'United States')}`; return; } calc(b.dataset.k); $('#cost', el).scrollIntoView({ behavior: 'smooth', block: 'center' }); }; });
  const calc = (k = 'Tin', tons = 25) => {
    const list = P.filter(([x, p]) => p.unit !== 'index' && !['Gold', 'Silver', 'Platinum', 'Iron ore'].includes(x));
    if (!list.some(([x]) => x === k)) k = 'Tin';
    const q = Store.prices[k], unit = q.unit === 'kg' ? 1000 : 1, W = worstMove(q.series);
    $('#cost', el).innerHTML = `<h2 class="pl-h">What a bad three months costs</h2><div style="display:flex;flex-wrap:wrap;gap:12px"><label class="sys-field"><span class="sys-field-label">Commodity</span><select class="sys-input" id="c-k">${list.map(([x]) => `<option value="${esc(x)}"${x === k ? ' selected' : ''}>${esc(priceLabel(x))}</option>`).join('')}</select></label><label class="sys-field"><span class="sys-field-label">Tons held</span><input class="sys-input" id="c-t" type="number" min="1" max="100000" value="${tons}" style="width:120px"></label></div>
    <div class="pl-figs"><div><b>$${Math.round(tons * unit * q.last).toLocaleString('en-US')}</b><span>Value at today's price</span></div><div><b>−$${Math.round(tons * unit * q.last * Math.abs(W.move)).toLocaleString('en-US')}</b><span>If the worst three months since ${monthName(shift(q.month, 36))} came again (${pctText(W.move)})</span></div></div><div><a class="sys-btn sys-btn--secondary sys-btn--sm" href="#/leads/list?com=${encodeURIComponent(COM[k])}">See ${esc(COM[k].toLowerCase())} leads</a></div>`;
    $('#c-k', el).onchange = e => calc(e.target.value, +$('#c-t', el).value || 25); $('#c-t', el).onchange = e => calc(k, Math.max(1, +e.target.value || 25));
  };
  calc();
}
const worstMove = s => { let m = 0; for (let i = 3; i < s.length; i++) m = Math.min(m, s[i] / s[i - 3] - 1); return { move: m }; };
const shift = (ym, n) => { const [y, m] = ym.split('-').map(Number), d = new Date(y, m - 1 - n, 1); return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}`; };

async function rules({ el, ui, esc, $, $$, app }) {
  await Store.ready(); ui.setAsOf('December 17, 2026');
  const order = { 'Starts soon': 0, 'In force': 1, Scheduled: 2, Watch: 3 }, R = Store.rules.slice().sort((a, b) => order[a.status] - order[b.status] || a.days - b.days);
  R.forEach(r => ui.addSource(`<h4 class="sys-card-label">${esc(r.name)}</h4><p class="pl-p"><a class="sys-link" href="${esc(r.source_url)}" target="_blank" rel="noopener">${esc(r.source_title)}</a>. ${esc(r.confidence)}.</p>`));
  ui.addMethod('<h4 class="sys-card-label">Which leads a rule touches</h4><p class="pl-p">Counted only when the product they import is named in the rule. Firms the rule would touch only if they also sell into that market are flagged in their own panel, not counted here.</p>');
  const n = r => Store.find({ rule: r.id }).filter(l => l.rules.some(x => x[0] === r.id && x[1] === 'direct')).length;
  el.innerHTML = `<div class="pl-col">${ui.pageHead({ title: 'Rules', sub: 'A rule change gives a cold call a date and a question.' })}${R.map(r => `<section class="sys-card"><div style="display:flex;flex-wrap:wrap;justify-content:space-between;gap:8px 20px;align-items:baseline"><h2 class="pl-h">${esc(r.name)}</h2><span style="font-weight:600">${r.days > 0 ? `${dayName(r.date)}, in ${r.days} days` : r.status === 'Watch' ? 'No decision yet' : `Since ${dayName(r.date)}`}</span></div><p class="pl-p">${esc(r.what)}</p><p class="pl-p"><strong>Who it hits.</strong> ${esc(r.who)}</p><pre class="dr">${esc(r.opener)}</pre>${r.note ? `<p class="pl-p" style="color:var(--sys-warn-ink,var(--sys-warn))">${esc(r.note)}</p>` : ''}<div style="display:flex;gap:8px"><button type="button" class="sys-btn sys-btn--secondary sys-btn--sm" data-c="${r.id}">Copy opener</button>${n(r) ? `<a class="sys-btn sys-btn--secondary sys-btn--sm" href="#/leads/list?rule=${r.id}">${n(r).toLocaleString('en-US')} leads</a>` : ''}</div></section>`).join('')}</div>`;
  $$('[data-c]', el).forEach(b => { b.onclick = () => copy(Store.ruleById[b.dataset.c].opener, 'Opener'); });
}

async function events({ el, ui, esc, $, $$, params, inspector, maps }) {
  await Store.ready(); ui.setAsOf('December 17, 2026');
  ui.addSource('<h4 class="sys-card-label">Dates</h4><p class="pl-p">Taken from each organiser\'s page on December 17, 2026. LME Week dates came from search results. Open an event for its link.</p>');
  el.innerHTML = `<div class="pl-col">${ui.pageHead({ title: 'Conferences', sub: 'Email before, meet there, call after. Each event lists who to invite.' })}<div id="ev-f"></div><div id="ev-l"></div></div>`;
  const open = e => { const L = Store.leadsFor(e); inspector.open({ title: esc(e.name), sub: esc(`${e.city}, ${e.country}`), color: '#559099', sections: [
    { html: ui.kv({ When: e.start ? dateRange(e.start, e.end) : 'Not announced', 'Days away': e.days > 0 ? String(e.days) : null, 'Public attendee list': e.list ? 'Yes' : 'No', 'Leads to invite': L.length.toLocaleString('en-US') }) + `<p class="pl-p" style="margin-top:12px">${esc(e.who)}</p>` },
    { label: 'Next step', html: `<p class="pl-p">${e.days > 35 ? `Send the first email by ${dayName(back(e.start, 35), false)}, five weeks out. Book meetings in the last two weeks.` : e.days > 0 ? 'Start today. Ask for a meeting at the event in the first email.' : 'Watch the organiser\'s page for the date.'}</p>${L.length ? `<div class="lk" style="margin-top:10px">${L.slice(0, 8).map(l => `<a href="#" data-l="${esc(l.id)}">${esc(l.name)}<span>${l.stage}</span></a>`).join('')}</div>` : ''}` },
    { label: 'Sources', html: `<p class="pl-p"><a class="sys-link" href="${esc(e.source_url)}" target="_blank" rel="noopener">${esc(e.organiser)}</a>${e.list_url ? ` · <a class="sys-link" href="${esc(e.list_url)}" target="_blank" rel="noopener">Who is going</a>` : ''}</p>` }], actions: [] });
    document.querySelectorAll('#inspector [data-l]').forEach(a => { a.onclick = x => { x.preventDefault(); openLead(Store.byId.get(a.dataset.l)); }; }); };
  const run = s => { const E = Store.events.filter(e => (!s.region || e.region === s.region) && (!s.com || e.commodities.includes(s.com) || (['Aluminum', 'Copper', 'Steel', 'Mixed metals'].includes(s.com) && e.commodities.includes('Scrap')))); f.setCount(`${E.length} events`);
    $('#ev-l', el).innerHTML = E.map(e => `<button type="button" class="ev" data-e="${e.id}"><span class="w">${e.start ? dateRange(e.start, e.end) : 'Date to come'}</span><span class="n"><b>${esc(e.name)}</b><span>${esc(e.city)}, ${esc(e.country)}</span></span><span class="c">${Store.leadsFor(e).length.toLocaleString('en-US')} leads to invite</span></button>`).join('') || ui.empty('No event fits.');
    $$('[data-e]', el).forEach(b => { b.onclick = () => open(Store.events.find(e => e.id === b.dataset.e)); }); };
  const f = ui.filters($('#ev-f', el), [{ key: 'region', label: 'Region', options: [...new Set(Store.events.map(e => e.region))] }, { key: 'com', label: 'Commodity', options: COMMODITIES }], run); run(f.state);
  if (params.id) { const e = Store.events.find(x => x.id === params.id); if (e) open(e); }
}
const back = (iso, n) => { const [y, m, d] = iso.split('-').map(Number), x = new Date(y, m - 1, d - n); return `${x.getFullYear()}-${String(x.getMonth() + 1).padStart(2, '0')}-${String(x.getDate()).padStart(2, '0')}`; };
export default { id: 'reasons', name: 'Reasons to call', color: '#c98a12', group: 'Work', views: [{ id: 'prices', name: 'Prices', render: prices }, { id: 'rules', name: 'Rules', render: rules }, { id: 'events', name: 'Conferences', render: events }] };
