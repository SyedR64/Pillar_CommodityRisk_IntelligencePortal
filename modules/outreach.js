/* Outreach: the sequence for one lead, the board for all of them, and the hand-off to the CRM. */
import { Store, dayShort } from '../assets/store.js?v=20261217i';
import { STEPS, drafts, asText, lookups } from '../assets/drafts.js?v=20261217i';
import { Pipeline, COLS } from '../assets/pipeline.js?v=20261217i';
import { openLead, stage, copy, place } from './lead.js?v=20261217i';

async function sequence({ el, ui, esc, $, $$, params, app }) {
  await Store.ready();
  const hot = Store.find({ stage: 'Hot' }), l = Store.byId.get(params.id) || hot[0], d = drafts(l), t = asText(l, d), on = Pipeline.has(l.id);
  const text = { email: 'Opens with their own import record, then the reason it matters this month.', connect: 'Two days later. No pitch.', call: 'They have seen the name twice. Ask, then listen.', message: 'Offers a meeting, in person if there is an event near them.' };
  el.innerHTML = `<div class="pl-col" style="max-width:820px">${ui.pageHead({ title: 'Sequence', sub: 'The import is the signal. The rest follows over eight days.', actions: on ? '<a class="sys-btn sys-btn--secondary sys-btn--sm" href="#/outreach/board">Open the board</a>' : '<button type="button" class="sys-btn sys-btn--primary sys-btn--sm" id="sq-add">Start outreach</button>' })}
  <label class="sys-field" style="max-width:420px"><span class="sys-field-label">Lead</span><select class="sys-input" id="sq-p">${[l, ...hot.filter(x => x !== l).slice(0, 30)].map(x => `<option value="${esc(x.id)}">${esc(x.name)}, ${esc(x.com.toLowerCase())}</option>`).join('')}</select></label>
  <ol class="seq"><li><span class="d">Day 0</span><div><div class="t"><strong>Signal</strong>${stage(l.stage)}</div><p class="pl-p">${esc(Store.reason(l))}</p></div></li>
  ${STEPS.map(s => `<li><span class="d">Day ${s.day}</span><div><div class="t"><strong>${s.name}</strong><button type="button" class="sys-btn sys-btn--ghost sys-btn--sm" data-c="${s.id}">Copy</button></div><p class="pl-p" style="margin-bottom:10px">${text[s.id]}</p><pre class="dr">${esc(t[s.id])}</pre></div></li>`).join('')}
  <li><span class="d">Who</span><div><div class="t"><strong>Find the right person</strong></div><div class="lk">${lookups(l).map(x => `<a href="${esc(x.url)}" target="_blank" rel="noopener">${esc(x.label)}<span>${esc(x.sub)}</span></a>`).join('')}</div></div></li></ol></div>`;
  $('#sq-p', el).onchange = e => app.go('outreach', 'sequence', { id: e.target.value });
  if (!on) $('#sq-add', el).onclick = () => { Pipeline.add(l.id); ui.toast(`${l.name} added to the board`); app.go('outreach', 'board'); };
  $$('[data-c]', el).forEach(b => { b.onclick = () => copy(t[b.dataset.c], STEPS.find(s => s.id === b.dataset.c).name); });
  ui.addMethod('<h4 class="sys-card-label">The drafts</h4><p class="pl-p">Built from the lead\'s own record. Nothing is sent from this site: copy a draft, check it, and send it yourself.</p>');
}

async function board({ el, ui, esc, $, $$ }) {
  await Store.ready();
  const paint = () => {
    const all = Pipeline.all().sort((a, b) => (a.due || '9').localeCompare(b.due || '9') || b.lead.score - a.lead.score);
    el.innerHTML = `<div class="pl-col" style="max-width:none">${ui.pageHead({ title: 'Board', sub: all.length ? `${all.length} firms in outreach. Drag a card, or use its button.` : 'Nothing in outreach yet.', actions: all.length ? '<button type="button" class="sys-btn sys-btn--ghost sys-btn--sm" id="bd-x">Clear</button><button type="button" class="sys-btn sys-btn--secondary sys-btn--sm" id="bd-csv">Export for CRM</button>' : '<button type="button" class="sys-btn sys-btn--primary sys-btn--sm" id="bd-ten">Add the 10 best hot leads</button>' })}
    ${all.length ? `<div class="bd">${COLS.map(c => { const X = all.filter(x => x.col === c.id); return `<section class="bd-col" data-col="${c.id}"><h3>${c.name}<span>${X.length}</span></h3>${X.map(x => `<article class="bd-card" draggable="true" tabindex="0" data-id="${esc(x.id)}"><b>${esc(x.lead.name)}</b><p>${esc(x.lead.com)}, ${esc(x.lead.city || x.lead.country)}</p><div class="r"><span>${x.due ? dayShort(x.due) : ''}</span>${COLS.findIndex(k => k.id === c.id) < 4 ? `<button type="button" class="sys-btn sys-btn--secondary sys-btn--sm" data-next="${esc(x.id)}">Done</button>` : ''}</div></article>`).join('')}</section>`; }).join('')}</div>` : ''}</div>`;
    const ten = $('#bd-ten', el); if (ten) ten.onclick = () => { Pipeline.add(Store.find({ stage: 'Hot' }).slice(0, 10).map(l => l.id)); paint(); };
    const csv = $('#bd-csv', el); if (csv) csv.onclick = () => ui.exportCSV(Pipeline.rows(all.map(x => x.lead)), null, 'pillar_outreach');
    const x = $('#bd-x', el); if (x) x.onclick = () => { if (confirm('Clear the board? This cannot be undone.')) { Pipeline.clear(); paint(); } };
    $$('[data-next]', el).forEach(b => { b.onclick = e => { e.stopPropagation(); Pipeline.next(b.dataset.next); paint(); }; });
    $$('.bd-card', el).forEach(c => { const go = () => openLead(Store.byId.get(c.dataset.id)); c.onclick = go; c.onkeydown = e => { if (e.key === 'Enter' && e.target === c) go(); }; c.ondragstart = e => e.dataTransfer.setData('text/plain', c.dataset.id); });
    $$('.bd-col', el).forEach(c => { c.ondragover = e => { e.preventDefault(); c.classList.add('over'); }; c.ondragleave = () => c.classList.remove('over'); c.ondrop = e => { e.preventDefault(); Pipeline.move(e.dataTransfer.getData('text/plain'), c.dataset.col); paint(); }; });
  };
  paint(); ui.addMethod('<h4 class="sys-card-label">Where this lives</h4><p class="pl-p">In this browser only. Your CRM stays the record: export from here and import there.</p>');
}

async function crm({ el, ui, esc, $ }) {
  await Store.ready();
  const paint = () => {
    const c = Pipeline.crm();
    el.innerHTML = `<div class="pl-col" style="max-width:820px">${ui.pageHead({ title: 'Your CRM', sub: 'Keep the CRM you have. Use it to see who is new, then send the new ones back.' })}
    <section class="sys-card"><h2 class="pl-h">1. See who you already know</h2><p class="pl-p">Choose a company export from your CRM. The file is read in this browser and goes nowhere.</p><div><label class="sys-btn sys-btn--primary sys-btn--sm" style="cursor:pointer">Choose a CSV file<input type="file" accept=".csv,text/csv" id="cr-f" hidden></label></div>${c ? `<p class="pl-p"><strong>${(c.matched ?? c.ids.length).toLocaleString('en-US')}</strong> of your ${c.rows.toLocaleString('en-US')} companies are on our lead list. <a class="sys-link" href="#/leads/list">Filter the list to new firms</a> or <button type="button" class="sys-btn sys-btn--ghost sys-btn--sm" id="cr-x">forget this file</button></p>` : ''}</section>
    <section class="sys-card"><h2 class="pl-h">2. Send the new ones back</h2><p class="pl-p">The export has one row per company, with the signal, the next step, its date and the first email.</p>${ui.kv({ Company: 'Company name, city, country, type', Signal: 'What they import, why now, score, source', Task: 'Next step and its date', Note: 'The first email, ready to edit' })}<div><button type="button" class="sys-btn sys-btn--secondary sys-btn--sm" id="cr-e">Export hot leads</button></div></section>
    <section class="sys-card"><h2 class="pl-h">3. Let results change the signals</h2><p class="pl-p">Log which signal opened each conversation. After a month, raise the ones that booked meetings in the <a class="sys-link" href="#/leads/signals">Signal lab</a>.</p></section></div>`;
    $('#cr-f', el).onchange = async e => { const f = e.target.files[0]; if (!f) return; const r = Pipeline.readCRM(await f.text()); ui.toast(`${r.matched} of ${r.rows} matched on "${r.column}"`); paint(); };
    $('#cr-e', el).onclick = () => ui.exportCSV(Pipeline.rows(Store.find({ stage: 'Hot' })), null, 'pillar_hot_leads');
    const x = $('#cr-x', el); if (x) x.onclick = () => { Pipeline.forgetCRM(); paint(); };
  }; paint();
}
export default { id: 'outreach', name: 'Outreach', color: '#005836', group: 'Work', views: [{ id: 'sequence', name: 'Sequence', render: sequence }, { id: 'board', name: 'Board', render: board }, { id: 'crm', name: 'CRM', render: crm }] };
