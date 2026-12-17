/* One lead in the side panel: why now, the next step, who to find, and every draft. Any screen can open it. */
import { Inspector, UI, esc, App } from '../assets/core.js?v=20261217i';
import { Store, SRC, FACTORS, monthShort, monthName, pctText, priceText, dateRange, dayName } from '../assets/store.js?v=20261217i';
import { drafts, asText, lookups, STEPS } from '../assets/drafts.js?v=20261217i';
import { Pipeline, COLS } from '../assets/pipeline.js?v=20261217i';

export const stage = s => `<span class="st" data-s="${s}">${s}</span>`;
export const STAGE_COLOR = { Hot: '#c8451b', Warm: '#c98a12', Cold: '#559099', New: '#005836' };
export const place = l => [...new Set([l.city, l.region, l.country].filter(Boolean))].slice(0, 2).join(', ');
export const move = x => x == null ? '<span class="mv">—</span>' : `<span class="mv ${x < 0 ? 'dn' : 'up'}">${pctText(x)}</span>`;
export const copy = async (t, what) => { try { await navigator.clipboard.writeText(t); UI.toast(`${what} copied`); } catch { UI.toast('Copy is blocked in this browser. Select the text instead.'); } };
export const activity = l => l.mask ? `<div class="act" role="img" aria-label="Imported in ${l.n} of ${l.mask.length} months">${[...l.mask].map((c, i) => `<i class="${c === '1' ? 'on' : ''}" title="${esc(monthName(Store.months[i]))}${c === '1' ? ': imported' : ''}"></i>`).join('')}</div><div class="act-x"><span>${monthShort(Store.months[0])}</span><span>${monthShort(Store.months.at(-1))}</span></div>` : '';

export function openLead(l) {
  const d = drafts(l), t = asText(l, d), p = Store.price(l), w = Store.swing(l), inP = Pipeline.has(l.id), g = (l.sig || []).slice(0, 6), only = l.src === 'sig', s = SRC[l.src] || {};
  const rules = l.rules.map(([id, how]) => [Store.ruleById[id], how]).filter(x => x[0]);
  const step = (id, text) => `<div class="t"><strong>${STEPS.find(x => x.id === id).name}</strong><button type="button" class="sys-btn sys-btn--ghost sys-btn--sm" data-copy="${id}">Copy</button></div><pre class="dr">${esc(text)}</pre>`;
  Inspector.open({
    title: esc(l.name), sub: esc(`${place(l)} · ${l.kind}`), color: STAGE_COLOR[l.stage], fold: true,
    sections: [
      g.length && { label: only ? 'What happened' : 'New signal', html: g.map(x => `<p class="pl-p" style="margin-bottom:10px"><strong>${esc(dayName(x.date))}.</strong> ${esc(x.what)} <a class="sys-link" href="${esc(x.url)}" target="_blank" rel="noopener">${esc(x.source)}</a></p>`).join('') + (g.some(x => ['recall', 'inspection'].includes(x.kind)) ? '<p class="pl-p">Background only: keep it out of your messages.</p>' : '') },
      !only && { label: 'Why now', html: `<p class="pl-p" style="margin-bottom:14px">${esc(Store.reason(l))}${l.epa ? ' Background only: keep it out of your messages.' : ''}</p>${activity(l)}${UI.kv({ Status: stage(l.stage), Score: String(l.score), Buys: esc(l.forms.join(', ')), ...(l.addr ? { Address: esc(l.addr) } : {}), [p ? 'Price, 3 months' : 'Commodity']: p ? move(p.chg3) + (w ? `, about $${w.usd.toLocaleString('en-US')} on ${w.on}` : '') : esc(l.com) })}` },
      { label: 'Next step', html: step('email', t.email) },
      { label: 'LinkedIn request, day 3', html: step('connect', t.connect) }, { label: 'Call, day 5', html: step('call', t.call) }, { label: 'LinkedIn message, day 8', html: step('message', t.message) },
      { label: 'Find the right person', html: `<div class="lk">${lookups(l).map(x => `<a href="${esc(x.url)}" target="_blank" rel="noopener">${esc(x.label)}<span>${esc(x.sub)}</span></a>`).join('')}</div>` },
      rules.length && { label: 'Rules that touch them', html: rules.map(([r, how]) => `<p class="pl-p" style="margin-bottom:8px"><strong>${esc(r.name)}</strong>${how === 'direct' ? '' : `, ${esc(how === 'watch' ? 'no decision yet' : how)}`}. ${esc(r.what)}</p>`).join('') },
      !only && { label: 'How the score is made', html: UI.kv(Object.fromEntries(FACTORS.map(f => [f.name, `${Math.round(l.f[f.id] * 100)} of 100`]))) },
      !only && { label: 'Sources', html: `<p class="pl-p"><a class="sys-link" href="${esc(s.url)}" target="_blank" rel="noopener">${esc(s.name)}</a>, ${esc(s.by)}. ${esc(s.asof)}.${p ? ` Prices: ${p.by || 'World Bank'}, ${monthName(p.month)}.` : ''}</p>` },
    ].filter(Boolean),
    actions: [
      inP ? { id: 'go', label: 'Open the board', onClick: () => App.go('outreach', 'board') } : { id: 'add', label: 'Start outreach', onClick: () => { Pipeline.add(l.id); UI.toast(`${l.name} added. Email first.`); openLead(l); } },
      { id: 'seq', label: 'See the sequence', onClick: () => App.go('outreach', 'sequence', { id: l.id }) },
    ],
  });
  document.querySelectorAll('#inspector [data-copy]').forEach(b => { b.onclick = () => copy(t[b.dataset.copy], STEPS.find(x => x.id === b.dataset.copy).name); });
}
/** The columns every leads table shares. */
export const leadColumns = [
  { key: 'name', label: 'Company', wrap: true, fmt: (v, l) => `<span class="co-name">${esc(v)}</span><span class="co-sub">${esc(place(l))}</span>` },
  { key: 'stage', label: 'Status', fmt: v => stage(v), sort: (a, b) => ['Cold', 'Warm', 'Hot'].indexOf(a.stage) - ['Cold', 'Warm', 'Hot'].indexOf(b.stage) },
  { key: 'com', label: 'Buys', fmt: (v, l) => `${esc(v)}<span class="co-sub">${esc(l.kind)}</span>` },
  { key: 'reason', label: 'Why now', wrap: true, fmt: (v, l) => esc(Store.reason(l)), sort: (a, b) => a.score - b.score },
  { key: 'score', label: 'Score', num: true },
];
