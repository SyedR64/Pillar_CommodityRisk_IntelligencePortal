/* Pillar GTM OS data store: loads the datasets once and answers the questions every screen asks.
   Stage (Hot, Warm, Cold) is a fact from the import record, set in build/build_leads.py. The score only orders leads
   inside a stage, and its weights belong to the visitor (the Signal lab writes them, every screen reads them). */
import { Data } from './core.js?v=20261217j';

export const COMMODITIES = ['Aluminum', 'Copper', 'Nickel', 'Zinc', 'Lead', 'Tin', 'Steel', 'Precious metals', 'Battery metals', 'Mixed metals', 'Coffee'];
export const STAGES = ['Hot', 'Warm', 'Cold'];
/** What kind of public event a new signal is. */
export const KINDS = { contract: 'Contract win', filing: 'Company filing', trade: 'Trade record', news: 'Announcement', permit: 'Permit', recall: 'Recall', inspection: 'Inspection', licence: 'Licence', job: 'Hiring', shipment: 'Shipment' };
const SIG_PRICE = { Coffee: 'Coffee, arabica', Aluminum: 'Aluminum', Copper: 'Copper', Nickel: 'Nickel', Zinc: 'Zinc', Lead: 'Lead', Tin: 'Tin' };
export const SRC = {
  uk: { name: 'UK importer register', by: 'HM Revenue and Customs', url: 'https://www.uktradeinfo.com/trade-data/latest-bulk-data-sets/', every: 'Monthly', asof: 'October 2026', licence: 'Contains public sector information licensed under the Open Government Licence v3.0.' },
  ca: { name: 'Canadian Importers Database', by: 'Innovation, Science and Economic Development Canada', url: 'https://ised-isde.canada.ca/site/canadian-importers-database/en', every: 'Yearly', asof: '2024 list', licence: 'Contains information licensed under the Open Government Licence – Canada.' },
  fda: { name: 'US food importer list', by: 'US Food and Drug Administration', url: 'https://www.fda.gov/food/importing-food-products-united-states/foreign-suppliers-verification-programs-fsvp-list-participants', every: 'Quarterly', asof: 'July to September 2026', licence: '' },
  sg: { name: 'Singapore company register', by: 'Accounting and Corporate Regulatory Authority', url: 'https://data.gov.sg/collections/2/view', every: 'Ongoing', asof: 'December 2026', licence: 'Contains information from data.gov.sg under the Singapore Open Data Licence.' },
  sba: { name: 'US small business loans', by: 'Small Business Administration', url: 'https://data.sba.gov/en/dataset/7-a-504-foia', every: 'Quarterly', asof: 'Loans to September 30, 2026', licence: '' },
  epa: { name: 'EPA penalty orders', by: 'US Environmental Protection Agency', url: 'https://echo.epa.gov/tools/data-downloads', every: 'Weekly', asof: 'Orders from 2022 to December 2026', licence: '' },
  us: { name: 'US ocean bills of lading', by: 'US Customs and Border Protection vessel manifests', url: 'https://www.ecfr.gov/current/title-19/chapter-I/part-103/subpart-C/section-103.31', every: 'Daily, through a data reseller', asof: 'April 2026 pull', licence: '' },
};

/* ── the score ────────────────────────────────────────────────────────────────────────────────────────────────────── */
export const FACTORS = [
  { id: 'recency', name: 'Recent import', hint: 'How lately the firm brought the commodity in' },
  { id: 'steady', name: 'Steady buying', hint: 'How many months it buys, so how often it is exposed' },
  { id: 'exposure', name: 'Exchange-priced form', hint: 'Cathode, scrap and green coffee move with the market; finished parts do not' },
  { id: 'price', name: 'Price move', hint: 'Three-month change and one-year swing of its commodity' },
  { id: 'rule', name: 'Rule change', hint: 'A dated rule that lands on this buyer' },
  { id: 'fit', name: 'Right size of firm', hint: 'A metal or coffee business without a trading desk of its own' },
];
export const DEFAULT_WEIGHTS = { recency: 25, steady: 15, exposure: 15, price: 15, rule: 15, fit: 15 };
const WKEY = 'pillar-weights';
const clamp = x => Math.max(0, Math.min(1, x));

/** Sources that show a firm in the trade, but never an import. */
const NO_IMPORT = new Set(['sg', 'sba', 'epa', 'sig']);

/** Each factor as 0 to 1 for one lead. This is the judgement in the product: change a line here and every screen re-ranks. */
export function factorsOf(l, price, rules) {
  const ago = l.src === 'uk' ? l.mask.length - 1 - l.mask.lastIndexOf('1') : null;                       // months since the last import
  const recency = l.src === 'uk' ? clamp(1 - ago * .1) : l.src === 'fda' ? .8 : l.src === 'us' ? .35 : NO_IMPORT.has(l.src) ? 0 : l.last === '2024' ? .15 : .08;
  const steady = l.src === 'uk' ? l.n / l.mask.length : l.src === 'ca' ? l.n / 3 * .8 : l.src === 'fda' ? .4 : NO_IMPORT.has(l.src) ? 0 : clamp(Math.log10(l.n || 1) / 3);
  const move = price ? clamp(Math.abs(price.chg3) / .25 * .5 + price.vol12 / .5 * .5) : .3;               // no public price series: neutral
  const rule = Math.max(0, ...l.rules.map(([id, how]) => { const r = rules[id]; if (!r) return 0; return how === 'direct' ? (r.days >= 0 && r.days <= 120 ? 1 : .5) : how === 'watch' ? .15 : .25; }));
  return { recency, steady, exposure: l.exp, price: move, rule, fit: l.big ? 0 : l.kind === 'Manufacturer or other' ? .4 : 1 };
}

/* ── loading ──────────────────────────────────────────────────────────────────────────────────────────────────────── */
let loading = null;
export const Store = {
  leads: [], byId: new Map(), months: [], prices: {}, world: [], rules: [], ruleById: {}, events: [], signals: [], signalsChecked: '', sources: [], built: '', weights: { ...DEFAULT_WEIGHTS }, _subs: new Set(),
  /** Resolves to Store with every dataset in place. Safe to call from any screen, any number of times. */
  ready() {
    return (loading ||= (async () => {
      const [L, P, R, E, S, G] = await Promise.all(['leads', 'prices', 'rules', 'events', 'sources', 'signals'].map(n => Data.load(n)));
      Store.months = L.months; Store.built = L.built; Store.prices = P.prices; Store.sources = S.items; Store.world = S.world;
      Store.rules = R.items.map(r => ({ ...r, days: r.date ? daysTo(r.date) : null })); Store.ruleById = Object.fromEntries(Store.rules.map(r => [r.id, r]));
      Store.events = E.items.map(e => ({ ...e, days: e.start ? daysTo(e.start) : null })).sort((a, b) => (a.start || '9') < (b.start || '9') ? -1 : 1);
      try { const w = JSON.parse(localStorage.getItem(WKEY)); if (w && FACTORS.every(f => Number.isFinite(w[f.id]))) Store.weights = w; } catch { /* first visit */ }
      Store.leads = L.rows.map(r => Object.fromEntries(L.cols.map((c, i) => [c, r[i]])));
      Store.leads.forEach(l => { l.f = factorsOf(l, Store.prices[l.price], Store.ruleById); Store.byId.set(l.id, l); });
      Object.values(Store.prices).forEach(p => { p.series = p.series.map(x => x[1]); });
      rescore();
      // A signal joins the lead it names. A firm we did not know gets a record of its own, found by id but kept out of the import list.
      Store.signals = G.items; Store.signalsChecked = G.checked;
      for (const s of G.items) {
        let l = Store.byId.get(s.co);
        if (!l) { l = { id: s.co, name: s.name, city: s.city, region: s.region, country: s.country, com: s.com, also: [], forms: [s.com], kind: s.com === 'Coffee' ? 'Coffee roaster or trader' : 'Manufacturer or other', big: false, stage: 'New', why: [], first: '', last: '', n: 0, mask: '', years: [], exp: .4, price: s.com === 'Steel' ? { 'United States': 'Steel, US', 'United Kingdom': 'Steel, UK' }[s.country] || null : SIG_PRICE[s.com] || null, rules: [], src: 'sig', lat: null, lon: null, addr: '' }; l.f = factorsOf(l, Store.prices[l.price], Store.ruleById); l.score = Math.max(0, 100 + 2 * daysTo(s.date)); Store.byId.set(l.id, l); }
        (l.sig ||= []).push(s);
      }
      return Store;
    })());
  },
  /** Change the weights (any numbers of 0 or more); every lead is scored again and subscribers are told. */
  setWeights(w, { save = true } = {}) { Store.weights = { ...Store.weights, ...w }; if (save) try { localStorage.setItem(WKEY, JSON.stringify(Store.weights)); } catch { /* private mode */ } rescore(); Store._subs.forEach(f => f(Store)); },
  resetWeights() { try { localStorage.removeItem(WKEY); } catch { /* private mode */ } Store.setWeights({ ...DEFAULT_WEIGHTS }, { save: false }); },
  onChange(fn) { Store._subs.add(fn); return () => Store._subs.delete(fn); },
  /** Leads that match, best first. { stage, com, country, why, rule, q, src, kind, located } all optional. */
  find({ stage, com, country, why, rule, q, src, kind, located, big } = {}) {
    const s = (q || '').trim().toLowerCase();
    return Store.leads.filter(l => (!stage || l.stage === stage) && (!com || l.com === com || l.also.includes(com)) && (!country || l.country === country) && (!why || l.why.includes(why)) && (!rule || l.rules.some(r => r[0] === rule))
      && (!src || l.src === src) && (!kind || l.kind === kind) && (big == null || l.big === big) && (!located || l.lat != null) && (!s || `${l.name} ${l.city} ${l.region} ${l.com} ${l.forms.join(' ')}`.toLowerCase().includes(s)))
      .sort((a, b) => STAGES.indexOf(a.stage) - STAGES.indexOf(b.stage) || (com ? (b.com === com) - (a.com === com) : 0) || b.score - a.score || a.name.localeCompare(b.name));
  },
  price(l) { return Store.prices[l.price] || null; },
  /** What the last three months did to an example order, at the benchmark price: { usd, on, down }. Null with no price series, an index, or a move under 2%.
      The amount is an example: no public record says how much a firm buys. */
  swing(l) {
    const p = Store.price(l), s = p?.series; if (!s || p.unit === 'index' || Math.abs(p.chg3) < .02) return null;
    const [n, on] = EXAMPLE[l.price] || [25, '25 tons'], raw = Math.abs(s.at(-1) - s.at(-4)) * (p.unit === 'kg' ? 1000 : 1) * n, step = 10 ** (Math.floor(Math.log10(raw)) - 1);
    return { usd: Math.floor(raw / step + .5) * step, on, down: p.chg3 < 0 };
  },
  /** Upcoming events for a lead: its commodity, its part of the world first. */
  eventsFor(l, n = 2) {
    const home = { uk: 'Europe', ca: 'Americas', us: 'Americas', fda: 'Americas', sba: 'Americas', epa: 'Americas', sg: 'Asia Pacific' }[l.src] || (/United States|Canada|Mexico|Brazil/.test(l.country) ? 'Americas' : /Singapore|Japan|Australia|Korea/.test(l.country) ? 'Asia Pacific' : 'Europe'), scrap = l.com === 'Mixed metals' || l.forms.some(f => /scrap/i.test(f));
    return Store.events.filter(e => e.days != null && e.days >= 0 && (e.commodities.includes(l.com) || (scrap && e.commodities.includes('Scrap'))))
      .sort((a, b) => (b.region === home) - (a.region === home) || a.days - b.days).slice(0, n);
  },
  /** Leads an event is worth pitching to before it opens. */
  leadsFor(e) { const reg = { Europe: ['uk'], Americas: ['ca', 'us', 'fda', 'sba', 'epa'], 'Asia Pacific': ['sg'] }[e.region] || ['sg', 'uk']; return Store.find().filter(l => reg.includes(l.src) && (e.commodities.includes(l.com) || (e.commodities.includes('Scrap') && (l.com === 'Mixed metals' || l.forms.some(f => /scrap/i.test(f)))))); },
  /** One sentence: why call this firm now. Every figure in it comes from the datasets. */
  reason(l) {
    if (l.src === 'sig') return `${l.sig[0].what} ${dayName(l.sig[0].date)}.`;
    const p = Store.price(l), form = boughtAs(l), out = [];
    if (l.why.includes('First import')) out.push(`Brought in ${form} for the first time in ${monthName(l.first)}`);
    else if (l.src === 'uk' && l.stage !== 'Cold') out.push(`Imported ${form} in ${l.n} of the last ${l.mask.length} months, most recently ${monthName(l.last)}`);
    else if (l.src === 'uk') out.push(`Imported ${form} in ${l.n} months, then stopped after ${monthName(l.last)}`);
    else if (l.src === 'fda') out.push('Brought coffee into the US between July and September 2026');
    else if (l.src === 'sba') out.push(loanText(l));
    else if (l.src === 'epa') out.push(epaText(l));
    else if (l.src === 'sg') out.push(`${l.forms[0]} in Singapore`);
    else if (l.src === 'ca') out.push(`On Canada's major-importer list for ${form} in ${l.years.join(', ')}`);
    else out.push(`${Number(l.n).toLocaleString('en-US')} ocean shipments in the April 2026 manifest pull`);
    const r = l.rules.map(([id, how]) => [Store.ruleById[id], how]).find(([r, how]) => r && how === 'direct');
    if (l.why.includes('Rule date') && r) out.push(`${r[0].short} ${r[0].days > 0 ? `starts ${dayName(r[0].date)}` : `started ${dayName(r[0].date)}`}`);
    else if (p && Math.abs(p.chg3) >= .05) out.push(`${priceLabel(l.price)} ${p.chg3 < 0 ? 'fell' : 'rose'} ${Math.abs(p.chg3 * 100).toFixed(0)}% in three months`);
    return out.join('. ') + '.';
  },
  counts(rows = Store.leads) { return Object.fromEntries(STAGES.map(s => [s, rows.filter(l => l.stage === s).length])); },
};
/** The example order: one container of coffee, a round lot of bullion, 25 tons of any other metal. */
const EXAMPLE = { 'Coffee, arabica': [19, 'a 19-ton container'], 'Coffee, robusta': [19, 'a 19-ton container'], Gold: [100, '100 ounces'], Platinum: [100, '100 ounces'], Silver: [5000, '5,000 ounces'] };
const money = n => n >= 1e6 ? `$${(n / 1e6).toFixed(1).replace('.0', '')} million` : `$${n.toLocaleString('en-US')}`;
/** A federal small business loan: [total, latest month, jobs]. */
export const loanText = l => `Approved for ${money(l.loan[0])} in federal small business loans, latest ${monthName(l.loan[1])}${l.loan[2] ? `. ${l.loan[2]} ${l.loan[2] === 1 ? 'job' : 'jobs'}` : ''}`;
/** Final EPA penalty orders: [total, latest month, how many, what over]. */
export const epaText = l => `${l.epa[2] === 1 ? 'EPA penalty order' : `${l.epa[2]} EPA penalty orders, latest`} in ${monthName(l.epa[1])}: $${l.epa[0].toLocaleString('en-US')} over ${l.epa[3].join(' and ')} rules`;
/** What to call the goods. The months are counted across every form of the metal, so name one form only when there is just one. */
export const boughtAs = l => (l.forms.length === 1 ? l.forms[0] : l.com).toLowerCase();
function rescore() {
  const W = Store.weights, sum = FACTORS.reduce((a, f) => a + Math.max(0, W[f.id] || 0), 0) || 1;
  for (const l of Store.leads) l.score = Math.round(FACTORS.reduce((a, f) => a + Math.max(0, W[f.id] || 0) * l.f[f.id], 0) / sum * 100);
}

/* ── words ────────────────────────────────────────────────────────────────────────────────────────────────────────── */
const MON = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];
export const daysTo = iso => { const [y, m, d] = iso.split('-').map(Number), t = new Date(); return Math.round((new Date(y, m - 1, d) - new Date(t.getFullYear(), t.getMonth(), t.getDate())) / 864e5); };
/** '202610', '2026-10' or '2024' in words. */
export const monthName = s => { const m = /^(\d{4})-?(\d{2})$/.exec(String(s || '')); return m ? `${MON[+m[2] - 1]} ${m[1]}` : String(s || ''); };
export const dayShort = iso => { const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(String(iso || '')); return m ? `${MON[m[2] - 1].slice(0, 3)} ${+m[3]}` : ''; };
export const monthShort = s => { const m = /^(\d{4})-?(\d{2})$/.exec(String(s || '')); return m ? `${MON[+m[2] - 1].slice(0, 3)} ${m[1]}` : String(s || ''); };
export const dayName = (iso, year = true) => { const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(String(iso || '')); return m ? `${MON[m[2] - 1]} ${+m[3]}${year ? `, ${m[1]}` : ''}` : ''; };
export const dateRange = (a, b) => { if (!a) return 'Dates not announced'; const x = a.split('-').map(Number), y = (b || a).split('-').map(Number), s = i => MON[i - 1].slice(0, 3); return a === b || !b ? `${s(x[1])} ${x[2]}, ${x[0]}` : x[1] === y[1] ? `${s(x[1])} ${x[2]}–${y[2]}, ${x[0]}` : `${s(x[1])} ${x[2]} – ${s(y[1])} ${y[2]}, ${y[0]}`; };
export const pctText = (x, d = 0) => x == null ? '—' : `${x > 0 ? '+' : x < 0 ? '−' : ''}${Math.abs(x * 100).toFixed(d)}%`;
export const priceLabel = k => ({ 'Coffee, arabica': 'Arabica', 'Coffee, robusta': 'Robusta', 'Steel, US': 'US steel', 'Steel, UK': 'UK imported steel' }[k] || k || '');
export const priceText = p => p?.unit === 'index' ? 'Index only, no price per ton' : p ? `$${p.last.toLocaleString('en-US', { maximumFractionDigits: p.last < 100 ? 2 : 0 })} per ${{ mt: 'ton', 'troy oz': 'ounce', kg: 'kilogram', dmtu: 'dry ton' }[p.unit] || p.unit}` : '';
