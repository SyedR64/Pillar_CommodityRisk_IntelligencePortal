/* Where the leads come from, and how the same idea works in countries that keep importer names private. */
import { Store } from '../assets/store.js?v=20261217h';
const ROUTE = { 'Names published': '#005836', 'Company register': '#559099', 'Paid shipment records': '#c98a12', 'No public names found': '#8b8f8b' };

async function data({ el, ui, esc, $ }) {
  await Store.ready();
  const n = Object.fromEntries(['uk', 'ca', 'us', 'fda', 'sg', 'sba', 'epa'].map(s => [s, Store.leads.filter(l => l.src === s).length]));
  const news = s => s.sig ? Store.signals.filter(x => s.sig.includes(x.source)).length : 0;
  const card = s => `<section class="sys-card"><div style="display:flex;justify-content:space-between;gap:16px;align-items:baseline"><h2 class="pl-h"><a href="${esc(s.url)}" target="_blank" rel="noopener" style="color:inherit">${esc(s.name)}</a></h2>${n[s.id] ? `<strong>${n[s.id].toLocaleString('en-US')} leads</strong>` : news(s) ? `<a class="sys-link" href="#/leads/new"><strong>${news(s)} new signals</strong></a>` : ''}</div><p class="pl-p">${esc(s.by)}</p>${ui.kv({ Gives: esc(s.gives), Updated: esc(s.every), Cost: esc(s.cost), Limit: esc(s.limit) })}</section>`;
  el.innerHTML = `<div class="pl-col">${ui.pageHead({ title: 'Data', sub: 'Public records first. Pay only where a government will not name the buyer.' })}<h2 class="pl-h">In use</h2><div class="pl-two">${Store.sources.filter(s => s.used).map(card).join('')}</div><h2 class="pl-h">Next to add</h2><div class="pl-two">${Store.sources.filter(s => !s.used).map(card).join('')}</div></div>`;
}
async function world({ el, ui, esc, $, maps, inspector }) {
  await Store.ready(); ui.setAsOf('December 17, 2026');
  ui.addMethod('<h4 class="sys-card-label">How sure we are</h4><p class="pl-p">Where a country is marked as not confirmed, we found no official page that says importer names are public or private. Ask a reseller for a sample before paying.</p>');
  el.innerHTML = `<div class="pl-col">${ui.pageHead({ title: 'Countries', sub: 'The import signal works everywhere. What changes is who will tell you the name.' })}<div id="w-m" style="height:340px;border-radius:var(--sys-r);overflow:hidden"></div><div id="w-t"></div></div>`;
  const show = c => inspector.open({ title: esc(c.country), sub: esc(c.route), color: ROUTE[c.route], sections: [{ html: `<p class="pl-p">${esc(c.first)}.</p>` }, { label: 'Next step', html: `<p class="pl-p">${esc(c.how)}</p>` }, { label: 'Sources', html: `<p class="pl-p"><a class="sys-link" href="${esc(c.url)}" target="_blank" rel="noopener">Page we read</a>${c.sure ? '' : '. Not confirmed by an official statement.'}</p>` }] });
  const m = maps.create($('#w-m', el), { center: [22, 30], zoom: 2, minZoom: 1 });
  maps.points(m, Store.world, { color: c => ROUTE[c.route], radius: 8, stroke: '#fff', cluster: false, onClick: show }); maps.legend(m, Object.entries(ROUTE).map(([label, color]) => ({ label, color })));
  ui.table($('#w-t', el), { rows: Store.world.map(c => ({ ...c, id: c.iso })), pageSize: 20, onRow: show, columns: [{ key: 'country', label: 'Country', fmt: v => `<span class="co-name">${esc(v)}</span>` }, { key: 'route', label: 'Who names the buyer', fmt: v => `<span class="st" style="--st:${ROUTE[v]}">${esc(v)}</span>` }, { key: 'first', label: 'What we found', wrap: true, fmt: (v, c) => esc(v) + (c.sure ? '' : '<span class="co-sub">Not confirmed</span>') }, { key: 'how', label: 'How we work it', wrap: true }] });
  return () => m.remove();
}
export default { id: 'sources', name: 'Sources', color: '#559099', group: 'Behind it', views: [{ id: 'data', name: 'Data', render: data }, { id: 'world', name: 'Countries', render: world }] };
