/* The growth plan: the film, and the plan it describes with live counts. */
import { Store } from '../assets/store.js?v=20261217j';
async function film({ el, ui, $ }) {
  await Store.ready();
  const c = Store.counts(), hot = w => Store.find({ stage: 'Hot', why: w }).length, sg = Store.find({ country: 'Singapore' }).length;
  el.innerHTML = `<div class="pl-col" style="max-width:920px">${ui.pageHead({ title: 'Growth plan', sub: 'Start from anyone buying, making, selling or shipping metal and coffee. Reach them the week something happens.' })}
  <video class="film" controls preload="metadata" playsinline poster="media/pillar-gtm.jpg?v=20261217j"><source src="media/pillar-gtm.mp4?v=20261217j" type="video/mp4"><track kind="captions" src="media/pillar-gtm.vtt?v=20261217j" srclang="en" label="English"></video>
  <section class="sys-card"><h2 class="pl-h">Three lists, one sequence</h2>${ui.kv({ Warm: `${c.Warm.toLocaleString('en-US')} firms importing now, open to every price move`, Cold: `${c.Cold.toLocaleString('en-US')} past importers and lookalikes`, Regulation: `${Store.leads.filter(l => l.rules.some(r => r[0] === 'uk-cbam-2027' && r[1] === 'direct')).length} firms face the UK carbon charge from January 1. Call the ${hot('Rule date')} that buy at least every other month first`, Signals: 'Imports, exports, new plants, contracts, filings, public notices, prices and rules', Sequence: 'Signal, email, LinkedIn request, call, LinkedIn message, demo' })}</section>
  <section class="sys-card"><h2 class="pl-h">The first 90 days</h2>${ui.kv({ 'Days 1 to 30': `Load the CRM, drop firms you already know, and call the ${c.Hot} hot leads first.`, 'Days 31 to 60': 'Test four signals side by side, up to 50 firms each. Book meetings around the spring events.', 'Days 61 to 90': `Keep the two signals that book meetings. Open Singapore with ${sg} registered traders.` })}</section>
  <section class="sys-card"><h2 class="pl-h">The signal test</h2><div id="pl-t"></div><p class="pl-p">Judge each one on meetings booked, not on opens.</p></section></div>`;
  ui.table($('#pl-t', el), { pageSize: 6, rows: [
    { id: 1, s: 'First import', n: hot('First import'), w: 'New to buying abroad. No habit yet for covering the price.' }, { id: 2, s: 'Rule about to start', n: hot('Rule date'), w: 'A date they cannot move and a cost they have not priced.' },
    { id: 3, s: 'Price shock', n: hot('Price shock'), w: 'Stock in hand is worth less than they paid.' }, { id: 4, s: 'Steady importer', n: Store.leads.filter(l => l.stage === 'Warm' && l.mask && l.n >= 12 && !l.big).length, w: 'Buys nearly every month, so every move reaches them.' }],
    columns: [{ key: 's', label: 'Signal', fmt: v => `<span class="co-name">${v}</span>` }, { key: 'n', label: 'Firms today', num: true }, { key: 'w', label: 'Why it might work', wrap: true }] });
  ui.addSource('<h4 class="sys-card-label">The film</h4><p class="pl-p">People and places are AI-generated. Signals and prices are real. The outreach, reply and booking are examples.</p>');
}
export default { id: 'plan', name: 'Growth plan', color: '#8b8f8b', group: 'Behind it', views: [{ id: 'film', name: 'Growth plan', render: film }] };
