/* Leads: the list, the map, and the signal lab that decides the order. */
import { Store, COMMODITIES, STAGES, SRC, FACTORS, DEFAULT_WEIGHTS } from '../assets/store.js?v=20261217i';
import { Pipeline } from '../assets/pipeline.js?v=20261217i';
import { newSignals } from './signals.js?v=20261217i';
import { openLead, leadColumns, STAGE_COLOR } from './lead.js?v=20261217i';

const sources = ui => Object.values(SRC).forEach(s => ui.addSource(`<h4 class="sys-card-label">${s.name}</h4><p class="pl-p"><a class="sys-link" href="${s.url}" target="_blank" rel="noopener">${s.by}</a>. ${s.asof}. ${s.licence}</p>`));
const scoreNote = ui => ui.addMethod('<h4 class="sys-card-label">Score</h4><p class="pl-p">Six signals, weighted in the Signal lab, put leads in order inside each status. The score is our judgement. The import record, dates and prices are facts.</p><p class="pl-p" style="margin-top:10px">Company type comes from the company name, so check it before you call.</p>');

async function list({ el, ui, esc, $, params }) {
  await Store.ready(); sources(ui); scoreNote(ui); ui.setAsOf('October 2026 imports');
  const countries = [...new Set(Store.leads.map(l => l.country).filter(Boolean))].sort();
  el.innerHTML = `<div class="pl-col" style="max-width:none">${ui.pageHead({ title: 'Leads', sub: 'Firms that buy across borders, with the reason to call each one.', actions: '<button type="button" class="sys-btn sys-btn--secondary sys-btn--sm" id="ld-csv">Export for CRM</button><button type="button" class="sys-btn sys-btn--primary sys-btn--sm" id="ld-add">Start outreach on top 10</button>' })}<div id="ld-f"></div><div id="ld-t"></div></div>`;
  let rows = []; const crm = !!Pipeline.crm();
  const run = s => { rows = Store.find({ ...s, rule: params.rule, stage: s.stage }); if (s.fresh) rows = rows.filter(l => !Pipeline.inCRM(l.id)); f.setCount(`${rows.length.toLocaleString('en-US')} ${rows.length === 1 ? 'firm' : 'firms'}`); t.update(rows); };
  const f = ui.filters($('#ld-f', el), [
    { key: 'q', label: 'Search company or town', type: 'search', value: params.q }, { key: 'stage', label: 'Status', options: STAGES, value: params.stage }, { key: 'com', label: 'Buys', options: COMMODITIES, value: params.com },
    { key: 'country', label: 'Country', options: countries, value: params.country }, { key: 'why', label: 'Reason', options: ['First import', 'Rule date', 'Price shock'], value: params.why },
    ...(crm ? [{ key: 'fresh', label: 'Not in our CRM', type: 'toggle', value: false }] : []),
  ], run);
  const t = ui.table($('#ld-t', el), { columns: leadColumns, rows: [], pageSize: 40, onRow: openLead });
  run(f.state);
  if (params.rule && Store.ruleById[params.rule]) $('#ld-f', el).insertAdjacentHTML('beforeend', `<p class="pl-p" style="margin-top:10px">Only firms touched by the ${esc(Store.ruleById[params.rule].name)}. <a class="sys-link" href="#/leads/list">Show all</a></p>`);
  if (params.open && Store.byId.has(params.open)) openLead(Store.byId.get(params.open));
  $('#ld-csv', el).onclick = () => ui.exportCSV(Pipeline.rows(rows), null, 'pillar_leads');
  $('#ld-add', el).onclick = () => { const n = Pipeline.add(rows.slice(0, 10).map(l => l.id)); ui.toast(n ? `${n} added to the board. Email first.` : 'Those ten are on the board already.'); };
  return Store.onChange(() => run(f.state));
}

async function map({ el, ui, maps, $, params }) {
  await Store.ready(); sources(ui);
  ui.addMethod('<h4 class="sys-card-label">Where a pin sits</h4><p class="pl-p">UK firms sit at their postcode, Canadian firms at their postal area, Singapore firms at the city. Firms whose source gives no usable address, such as the US coffee list, are left off.</p>');
  el.innerHTML = `<div class="pl-map"><div class="lf"></div><div class="pl-mapbar"><select class="sys-input" id="mp-s" aria-label="Status"><option value="">Hot, warm and cold</option>${STAGES.map(s => `<option>${s}</option>`).join('')}</select><select class="sys-input" id="mp-c" aria-label="Commodity"><option value="">All commodities</option>${COMMODITIES.map(s => `<option>${s}</option>`).join('')}</select></div></div>`;
  const m = maps.create($('.lf', el), { center: [35, -20], zoom: 2, minZoom: 2 }); let layer = null;
  const draw = fit => { layer?.remove(); const rows = Store.find({ stage: $('#mp-s', el).value, com: $('#mp-c', el).value, located: true }).reverse(); layer = maps.points(m, rows, { color: l => STAGE_COLOR[l.stage], radius: l => ({ Hot: 7, Warm: 5.5, Cold: 4.5 }[l.stage]), stroke: '#fff', onClick: openLead, cluster: true, clusterZoom: 5 }); if (fit) layer.fit(); };
  if (params.com) $('#mp-c', el).value = params.com; if (params.stage) $('#mp-s', el).value = params.stage;
  $('#mp-s', el).onchange = () => draw(); $('#mp-c', el).onchange = () => draw();
  maps.legend(m, STAGES.map(s => ({ color: STAGE_COLOR[s], label: s }))); draw(); if (params.at === 'uk') m.setView([53.2, -1.8], 7);
  return () => m.remove();
}

async function signals({ el, ui, esc, $, $$ }) {
  await Store.ready(); scoreNote(ui);
  el.innerHTML = `<div class="pl-col">${ui.pageHead({ title: 'Signal lab', sub: 'Move a slider and every list on the site re-orders. Run two settings against each other and keep the one that books more meetings.' })}
  <div class="pl-two pl-lab"><section class="sys-card"><div class="lab">${FACTORS.map(f => `<div class="lab-row"><label for="w-${f.id}">${f.name}</label><output id="o-${f.id}"></output><input type="range" id="w-${f.id}" min="0" max="50" step="5" data-w="${f.id}"><small>${f.hint}</small></div>`).join('')}<button type="button" class="sys-btn sys-btn--secondary sys-btn--sm" id="lab-r">Reset</button></div></section><section><h2 class="pl-h" style="margin-bottom:14px">New top 12</h2><div id="lab-t"></div></section></div></div>`;
  const paint = () => { FACTORS.forEach(f => { $(`#w-${f.id}`, el).value = Store.weights[f.id]; $(`#o-${f.id}`, el).textContent = Store.weights[f.id]; }); t.update(Store.find().sort((a, b) => b.score - a.score).slice(0, 12)); };
  const t = ui.table($('#lab-t', el), { columns: leadColumns.filter(c => c.key !== 'com'), rows: [], pageSize: 12, onRow: openLead });
  $$('[data-w]', el).forEach(i => { i.oninput = () => Store.setWeights({ [i.dataset.w]: +i.value }); });
  $('#lab-r', el).onclick = () => Store.resetWeights(); paint(); return Store.onChange(paint);
}
export default { id: 'leads', name: 'Leads', color: '#c8451b', group: 'Work', views: [{ id: 'new', name: 'New signals', render: newSignals }, { id: 'list', name: 'List', render: list }, { id: 'map', name: 'Map', flush: true, render: map }, { id: 'signals', name: 'Signal lab', render: signals }] };
