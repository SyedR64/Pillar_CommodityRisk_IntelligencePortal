/* What to say to one lead, and when. Every sentence is built from that lead's own record, so nothing is sent that the data
   does not support. The order is the one the plan calls for: signal, email, LinkedIn request, call, LinkedIn message. */
import { Store, boughtAs, dayName, monthName, priceLabel, dateRange } from './store.js?v=20261217k';

export const STEPS = [
  { id: 'email', name: 'Email', day: 1 }, { id: 'connect', name: 'LinkedIn request', day: 3 },
  { id: 'call', name: 'Call', day: 5 }, { id: 'message', name: 'LinkedIn message', day: 8 },
];
/** Who usually owns the price risk at each kind of firm, best first. */
export const WHO = {
  'Recycler': ['Managing director', 'Commercial manager'], 'Coffee roaster or trader': ['Head of coffee', 'Finance director'],
  'Metal merchant or stockist': ['Managing director', 'Trading manager'], 'Refiner or bullion dealer': ['Finance director', 'Head of trading'],
  'Foundry or forge': ['Purchasing manager', 'Finance director'], 'Galvanizer or plater': ['Purchasing manager', 'Finance director'],
  'Battery maker': ['Head of procurement', 'Finance director'], 'Wire, tube or extrusion maker': ['Purchasing director', 'Finance director'],
  'Manufacturer or other': ['Finance director', 'Head of procurement'],
};
const british = l => ['uk', 'sg'].includes(l.src) || (l.src === 'sig' && ['United Kingdom', 'Ireland', 'Singapore'].includes(l.country));
const local = (l, s) => british(l) ? s.replace(/aluminum/g, 'aluminium').replace(/Aluminum/g, 'Aluminium') : s;
const TRADE_ONLY = new Set(['sg', 'sba', 'epa', 'sig']);   // the record shows the trade, not a purchase
export const thing = l => local(l, TRADE_ONLY.has(l.src) ? ({ 'Mixed metals': 'metals', Coffee: 'coffee' }[l.com] || l.com.toLowerCase()) : boughtAs(l).replace(/^unwrought /, ''));
const short = l => l.name.replace(/,?\s+(Pte Ltd|Ltd|Limited|PLC|LLC|LLP|Inc|Corp|Co)\.?$/i, '').replace(/\s+(Pte|Co)\.?$/i, '').trim();

/** What we saw: one sentence of fact. */
function saw(l) {
  const co = short(l), t = thing(l);
  if (l.src === 'sig') { const s = l.sig[0], on = dayName(s.date, false);
    if (s.kind === 'contract') return `I saw that ${co} won a contract on ${on} that involves ${t}. Congratulations.`;
    if (s.kind === 'filing') {   // a phrase match, often standard risk wording: say the report mentions it, never what the firm said or felt
      const own = `${co}'${/s$/i.test(co) ? '' : 's'}`, [, doc, words] = s.what.match(/^Its (.+?) to investors mentions “(.+?)”/) || [];
      return doc ? `I saw that ${own} ${on} ${doc} mentions ${words.replace(/^midwest premium$/i, 'the Midwest premium on aluminum')}.` : `I saw ${own} ${on} filing.`; }
    if (s.kind === 'trade') return `I saw ${co} named in a ${s.source} notice on ${on} that involves ${t}.`;
    if (s.kind === 'news') return `I read the ${on} news about ${co}.`;
    return `I see ${co} works with ${t}${l.city ? ` in ${l.city}` : ''}.`; }
  if (l.src === 'uk' && l.why.includes('First import')) return `${co} shows up on the UK importer register for ${t} for the first time in ${monthName(l.first)}.`;
  if (l.src === 'uk' && l.stage !== 'Cold') return `The UK importer register shows ${co} bringing in ${t} in ${l.n} of the last ${l.mask.length} months.`;
  if (l.src === 'uk') return `${co} was importing ${t} until ${monthName(l.last)}, and the UK register has nothing since.`;
  if (l.src === 'ca') return `${co} is on Canada's list of major ${t} importers for ${l.years.join(' and ').replace(/ and (?=.* and )/g, ', ')}.`;
  if (l.src === 'fda') return `${co} was on the FDA's list of food importers last quarter, so I take it you buy some of your coffee directly.`;
  if (l.src === 'sba' || l.src === 'epa') return `I see ${co} works in ${l.kind === 'Recycler' ? (l.com === 'Mixed metals' ? 'scrap metal' : `${t} scrap`) : t}${l.city ? ` in ${l.city}` : ''}.`;
  if (l.src === 'sg') return `${co} is registered in Singapore as a ${l.forms[0].replace('Registered ', '')}.`;
  return `${co} shows up in US sea import records for ${t}.`;
}
/** Why now: the strongest dated reason first, then the price, then the plain case. */
export function whyNow(l) {
  const p = Store.price(l), w = Store.swing(l), pc = local(l, priceLabel(l.price)), sum = w ? `, about $${w.usd.toLocaleString('en-US')} on ${w.on} at the benchmark price` : '';
  const also = p && Math.abs(p.chg3) >= .02 ? ` ${pc} is ${p.chg3 < 0 ? 'down' : 'up'} ${Math.abs(p.chg3 * 100).toFixed(0)}% since ${threeBack(p.month)}${sum}.` : '';
  const r = l.rules.map(([id, how]) => [Store.ruleById[id], how]).find(([r, how]) => r && how === 'direct' && r.status !== 'Watch');
  if (r && (l.why.includes('Rule date') || l.src === 'us')) return { kind: 'rule', rule: r[0], text: `${also} ${local(l, r[0].opener)}`.trim() };   // the rule's own question stays last
  if (p && Math.abs(p.chg3) >= .05) {
    const n = Math.abs(p.chg3 * 100).toFixed(0), c = local(l, priceLabel(l.price)), m = threeBack(p.month);
    return { kind: 'price', price: p, text: p.chg3 < 0 ? `${c} is down ${n}% since ${m}${sum}. Stock bought then is worth less than you paid for it.` : `${c} is up ${n}% since ${m}${sum}. Orders you quoted then cost more to fill.` };
  }
  return { kind: 'plain', text: 'You agree a price with your supplier weeks before you sell, and the market moves in between.' + also };
}
function threeBack(month) { const [y, m] = month.split('-').map(Number), d = new Date(y, m - 4, 1); return monthName(`${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}`).split(' ')[0]; }

/** The drafts for a lead: { email:{subject,body}, connect, call:{open,ask,voicemail}, message, event }. */
export function drafts(l) {
  const why = whyNow(l), t = thing(l), ev = Store.eventsFor(l, 1)[0], co = short(l);
  const pillar = 'Pillar places a hedge to match each purchase, from one ton up, to protect the margin you quoted.';
  const subject = why.kind === 'rule' ? (why.rule.days > 0 ? `${local(l, why.rule.name)}, ${dayName(why.rule.date, false)}` : local(l, why.rule.name)) : why.kind === 'price' ? `${local(l, priceLabel(l.price))} ${why.price.chg3 < 0 ? 'down' : 'up'} ${Math.abs(why.price.chg3 * 100).toFixed(0)}% in three months` : `${t[0].toUpperCase() + t.slice(1)} price risk at ${co}`;
  return {
    why, event: ev,
    email: { subject, body: `Hi [first name],\n\n${saw(l)}\n\n${why.text}\n\n${pillar} Could I show you what that would have done on your last few orders? Fifteen minutes is enough.\n\n[your name]` },
    connect: `Hi [first name], I work with firms that buy ${t} from abroad, on the price risk between buying and selling. Good to connect.`,
    call: { open: `Hi [first name], it's [your name] at Pillar. I sent you a note about ${why.kind === 'rule' ? local(l, why.rule.short).replace(/^The /, 'the ').replace(/^New /, 'the new ') : why.kind === 'price' ? `the ${local(l, priceLabel(l.price)).toLowerCase()} price` : `${t} prices`}. Is now a bad time?`,
      ask: [`How long is it between agreeing a price for ${t} and selling it?`, 'What happens to your margin when the price moves in between?', 'Who decides whether to fix the price, and how do they do it today?'],
      voicemail: `It's [your name] at Pillar, about ${t} prices. I'll put two lines in an email.` },
    message: ev ? `Thanks for connecting. ${ev.start ? `Will you be at ${ev.name} in ${ev.city}, ${dateRange(ev.start, ev.end)}?` : `Are you going to ${ev.name}?`} If not, I can walk you through it on a call next week.` : 'Thanks for connecting. Would a short call next week work? I can bring an example on your own orders.',
  };
}
export const asText = (l, d = drafts(l)) => ({ email: `Subject: ${d.email.subject}\n\n${d.email.body}`, connect: d.connect, call: `${d.call.open}\n\nAsk:\n${d.call.ask.map(x => '- ' + x).join('\n')}\n\nVoicemail: ${d.call.voicemail}`, message: d.message });

/** Links that look a firm up by name. They open in a new tab; nothing is sent until the person clicks. */
export function lookups(l) {
  const q = encodeURIComponent(short(l)), out = (WHO[l.kind] || WHO['Manufacturer or other']).map(w => ({ label: w, sub: 'LinkedIn', url: `https://www.linkedin.com/search/results/people/?keywords=${encodeURIComponent(`${short(l)} ${w}`)}` }));
  if (l.src === 'uk' && !l.base) out.push({ label: 'Directors and accounts', sub: 'Companies House', url: `https://find-and-update.company-information.service.gov.uk/search/companies?q=${q}` });
  if (l.src === 'ca') out.push({ label: 'Company record', sub: 'Canada business registries', url: `https://ised-isde.canada.ca/cbr/srch?q=${q}` });
  if (l.src === 'sba' || l.src === 'epa') out.push({ label: 'Owners and officers', sub: 'State business register', url: `https://www.google.com/search?q=${encodeURIComponent(`${l.region} secretary of state business search ${short(l)}`)}` });
  out.push({ label: 'Website', sub: 'Web search', url: `https://www.google.com/search?q=${encodeURIComponent(`${short(l)} ${l.city || l.region || l.country}`)}` });
  return out;
}
