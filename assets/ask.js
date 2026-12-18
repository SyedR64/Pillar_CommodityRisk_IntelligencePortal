/* Ask: the chat panel. Claude answers when the server has a key (chat.js). answer() below is the backup: no model and no key,
   each answer is a lookup in the site's own data. The order of its checks matters: a named company first, then events, rules,
   prices, sources, leads. */
import { App, esc } from './core.js?v=20261217k';
import { Session } from './session.js?v=20261217k';
import { Chat, toHtml } from './chat.js?v=20261217k';
import { Store, COMMODITIES, DEFAULT_WEIGHTS, SRC, dateRange, dayName, pctText, priceLabel } from './store.js?v=20261217k';
import { asText } from './drafts.js?v=20261217k';

const $ = (s, r = document) => r.querySelector(s);
const WORDS = { Aluminum: /alumin|aluminium/, Copper: /copper|cathode/, Nickel: /nickel|stainless/, Zinc: /zinc/, Lead: /\blead (metal|buyer|importer|scrap)|\blead-acid/, Tin: /\btin\b|solder/, Steel: /steel|\biron\b/, 'Precious metals': /gold|silver|platin|pallad|precious|bullion/, 'Battery metals': /lithium|cobalt|batter/, 'Mixed metals': /mixed metal/, Coffee: /coffee|arabica|robusta|roaster/ };
const PLACES = { 'United Kingdom': /\buk\b|britain|british|england|united kingdom/, Canada: /canad/, 'United States': /\bus\b|\busa\b|america|united states/, Singapore: /singapore|\basia/ };
const RULES = [[/uk carbon|uk cbam|britain.*carbon|carbon charge/, 'uk-cbam-2027'], [/eu carbon|eu cbam|certificate/, 'eu-cbam-definitive-2027'], [/deforest|eudr/, 'eu-eudr-2026'], [/cbam|carbon border/, 'uk-cbam-2027'], [/copper tariff|copper duty/, 'us-232-copper'], [/refined copper/, 'us-232-refined-copper'], [/quota|eu steel/, 'eu-steel-regulation-2026'], [/tariff|section 232|\b232\b/, 'us-232-alu-steel'], [/scrap export|waste ship/, 'eu-wsr-scrap-2027']];
const many = (n, w) => `${n.toLocaleString('en-US')} ${w}${n === 1 ? '' : 's'}`;
const leadRow = l => ({ title: l.name, sub: Store.reason(l), right: l.stage, lead: l });
const list = (say, leads, href) => ({ say, rows: leads.slice(0, 6).map(leadRow), more: leads.length > 6 ? { label: `See all ${leads.length.toLocaleString('en-US')}`, href } : null });

/** Answer one question. Returns { say, rows:[{title,sub,right,lead|href}], text, more:{label,href} }. */
export async function answer(q) {
  await Store.ready();
  const s = ` ${q.toLowerCase().replace(/[’']/g, "'")} `, com = COMMODITIES.find(c => WORDS[c].test(s)), country = Object.keys(PLACES).find(c => PLACES[c].test(s));
  const stage = /\bhot\b/.test(s) ? 'Hot' : /\bwarm\b|buying now|exposed/.test(s) ? 'Warm' : /\bcold\b|prior|lapsed|used to/.test(s) ? 'Cold' : '';
  // 1. a company by name (the longest name that appears in the question)
  const bare = x => x.toLowerCase().replace(/\b(pte|ltd|limited|plc|llc|inc|co|company|corp)\b\.?/g, '').replace(/[^a-z0-9]+/g, ' ').trim(), hay = ` ${bare(q)} `;
  const named = Store.leads.filter(l => { const n = bare(l.name); return n.length > 5 && n.includes(' ') && hay.includes(` ${n} `); }).sort((a, b) => b.name.length - a.name.length)[0];
  if (named) {
    if (/write|draft|email|message|say to|linkedin/.test(s)) return { say: `First email to ${named.name}. ${Store.reason(named)}`, text: asText(named).email, rows: [{ ...leadRow(named), title: 'Open the full sequence', sub: 'Email, LinkedIn request, call, LinkedIn message' }] };
    return { say: Store.reason(named), rows: [leadRow(named)] };
  }
  // 2. markets that publish no names
  const w = Store.world.find(x => s.includes(x.country.toLowerCase()) || (x.country === 'Japan' && /japan|tokyo/.test(s)));
  if (w && !country && !/event|conference/.test(s)) return { say: `${w.first}. ${w.how}`, rows: [{ title: 'How we work each country', sub: '16 markets', href: '#/sources/world' }, ...Store.events.filter(e => e.country === w.country && e.days >= 0).map(evRow)] };
  // 3. events
  if (/event|conference|convention|\bshow\b|fair|lme week|meet/.test(s)) {
    const reg = /asia|singapore|japan|china/.test(s) ? 'Asia Pacific' : /europe|uk|london/.test(s) ? 'Europe' : /america|\bus\b/.test(s) ? 'Americas' : null;
    const ev = Store.events.filter(e => e.days != null && e.days >= 0 && (!com || e.commodities.includes(com)) && (!reg || e.region === reg));
    return { say: ev.length ? `${many(ev.length, 'dated event')}${com ? ` for ${com.toLowerCase()}` : ''}${reg ? ` in ${reg === 'Americas' ? 'the Americas' : reg}` : ''}. Next: ${ev[0].name}, ${ev[0].city}, ${dateRange(ev[0].start, ev[0].end)}.` : 'No dated event fits that yet.', rows: ev.slice(0, 6).map(evRow), more: { label: 'All events', href: '#/reasons/events' } };
  }
  // 4. rules
  const rid = RULES.find(([re]) => re.test(s))?.[1];
  if (rid && Store.ruleById[rid]) { const r = Store.ruleById[rid], L = Store.find({ rule: rid, com, stage }).filter(l => l.rules.some(x => x[0] === rid && x[1] === 'direct')); return { ...list(`${r.what} ${r.date ? (r.days > 0 ? `Starts ${dayName(r.date)}.` : `Since ${dayName(r.date)}.`) : ''} ${L.length ? `It lands on ${many(L.length, 'lead')}.` : ''}`, L, `#/leads/list?rule=${rid}`) }; }
  if (/rule|regulat/.test(s) && !/buyer|lead|importer|firm|compan/.test(s)) return { say: 'These rules have a date or are already in force.', rows: Store.rules.slice(0, 8).map(r => ({ title: r.name, sub: r.date_label, right: dayName(r.date), href: '#/reasons/rules' })) };
  // 5. prices
  if (/moved|price|volatil|fell|fall|drop|rose/.test(s) && !/lead/.test(s)) { const P = Object.entries(Store.prices).sort((a, b) => Math.abs(b[1].chg3) - Math.abs(a[1].chg3)); return { say: `${priceLabel(P[0][0])} moved most: ${pctText(P[0][1].chg3)} in the three months to November.`, rows: P.slice(0, 6).map(([k, p]) => ({ title: priceLabel(k), sub: `${pctText(p.chg12)} over a year`, right: pctText(p.chg3), href: '#/reasons/prices' })) }; }
  // 6. where it comes from, and counts
  if (/where.*(data|from)|source|how do (we|you) know|\breal\b/.test(s)) return { say: `Every one of the ${Store.leads.length.toLocaleString('en-US')} leads comes from a public record. None of them has been contacted yet.`, rows: Object.values(SRC).map(x => ({ title: x.name, sub: x.by, right: x.asof, href: '#/sources/data' })) };
  const firsts = /first import|new importer/.test(s);
  if (/how many/.test(s)) { const L = Store.find({ stage, com, country }), c = Store.counts(L); return { say: `${many(L.length, 'lead')}${com ? ` in ${com.toLowerCase()}` : ''}${country ? ` in ${country === 'Singapore' || country === 'Canada' ? country : 'the ' + country}` : ''}: ${c.Hot} hot, ${c.Warm} warm, ${c.Cold} cold.`, rows: [] , more: { label: 'Open the list', href: '#/leads/list' } }; }
  // 7. leads
  if (com || country || stage || firsts || /lead|call|buyer|importer|exposed|reach|work first|dealer/.test(s)) {
    let f = { com, country, stage: stage || (firsts ? 'Hot' : ''), why: firsts ? 'First import' : /rule/.test(s) ? 'Rule date' : '' }, L = Store.find(f);
    if (/scrap|recycl/.test(s)) L = L.filter(l => l.kind === 'Recycler' || l.forms.some(x => /scrap/i.test(x)));
    if (!com && !country && !stage && !firsts) { Object.assign(f, Session.role().find || {}); L = Store.find(f); }
    const qs = new URLSearchParams(Object.entries(f).filter(x => x[1])).toString();
    return list(L.length ? `${many(L.length, 'lead')}. Start with ${L[0].name}.` : 'No lead fits that yet. Try a wider question.', L, `#/leads/list?${qs}`);
  }
  return { say: 'I can answer about leads, prices, rules, events and sources. Try a company name, or one of these.', rows: (Session.role().prompts || []).map(p => ({ title: p, ask: p })) };
}
const evRow = e => ({ title: e.name, sub: `${e.city}, ${e.country}`, right: e.start ? dateRange(e.start, e.end) : 'No date yet', href: `#/reasons/events?id=${e.id}` });

/* The conversation. It lives as long as the page does, so closing the panel loses nothing. Each turn:
   { q, text, firms, status, busy, note, say, rows, draft, more }. An AI answer has text; a looked-up one has say and rows. */
let turns = [], stop = null;
const sent = t => t.text || [t.say, ...(t.rows || []).map(r => `- ${r.title}${r.sub ? `: ${r.sub}` : ''}`), t.draft].filter(Boolean).join('\n');
const history = () => turns.filter(t => !t.busy && !t.failed && sent(t)).slice(-6).flatMap(t => [{ role: 'user', content: t.q }, { role: 'assistant', content: sent(t) }]);
const ownWeights = () => Object.keys(DEFAULT_WEIGHTS).some(k => Store.weights[k] !== DEFAULT_WEIGHTS[k]);

export const Ask = {
  async open(q = '') {
    if (!$('.ask-bg')) {
      const bg = document.createElement('div'), back = document.activeElement; bg.className = 'ask-bg';
      bg.innerHTML = `<div class="ask" role="dialog" aria-modal="true" aria-label="Ask"><div class="ask-top"><h2 class="pl-h">Ask</h2><span><button type="button" class="sys-btn sys-btn--ghost sys-btn--sm" data-new hidden>New chat</button><button type="button" class="sys-btn sys-btn--ghost sys-btn--sm" data-close>Close</button></span></div>
        <div class="ask-out" aria-live="polite"></div>
        <div class="ask-foot"><form class="sys-askbox"><input type="text" aria-label="Your question" maxlength="2000" autocomplete="off"><button class="sys-btn sys-btn--primary" type="submit">Ask</button></form><p class="ask-fine">Answers come from this site's data. Check before you send anything.</p></div></div>`;
      document.body.appendChild(bg); const close = () => { bg.remove(); removeEventListener('keydown', key); back?.focus?.(); };
      const key = e => { if (e.key === 'Escape') close(); if (e.key === 'Tab') { const f = [...bg.querySelectorAll('button:not([hidden]),input,a[href]')], a = f[0], z = f[f.length - 1]; if (e.shiftKey && document.activeElement === a) { e.preventDefault(); z.focus(); } else if (!e.shiftKey && document.activeElement === z) { e.preventDefault(); a.focus(); } } };
      bg.onclick = e => { if (e.target === bg) close(); }; addEventListener('keydown', key); bg._close = close; $('[data-close]', bg).onclick = close;
      $('[data-new]', bg).onclick = () => { stop?.abort(); turns = []; Ask.paint(); $('input', bg).focus(); };
      $('form', bg).onsubmit = e => { e.preventDefault(); if (stop) return stop.abort(); const i = $('input', bg), v = i.value.trim(); if (v) { i.value = ''; Ask.run(v); } };
      $('.ask-out', bg).onclick = Ask.press;
    }
    await Session.ready(); const bg = $('.ask-bg'); if (!bg) return;
    $('input', bg).placeholder = Session.role().question || 'Ask about a lead, a price or a rule'; $('input', bg).focus(); Chat.live();
    if (q) return Ask.run(q);
    Ask.paint(true);
  },
  /** One question: the AI if it is on, the site's own lookups if it is not or if it cannot start. */
  async run(q) {
    stop?.abort(); const past = history(), t = { q, text: '', firms: [], status: 'Thinking', busy: true }, ctl = new AbortController(); turns.push(t); stop = ctl; Ask.paint(true);
    let live = false; window.va?.('pageview', { path: '/chat-question' });   // counts that a question was asked, never what it said
    try {
      [live] = await Promise.all([Chat.live(), Store.ready(), Session.ready()]);
      if (live && !ctl.signal.aborted) await Chat.ask({ question: q, messages: past, role: Session.role().title, page: document.title.split(' · ')[0], ...(ownWeights() ? { weights: Store.weights } : {}) }, e => {
        if (e.type === 'text') { t.text += e.text; t.status = ''; } else if (e.type === 'status') t.status = e.text; else if (e.type === 'firms') t.firms.push(...e.firms);
        else if (e.type === 'error') { if (t.text) t.note = e.message; else throw Object.assign(new Error(e.message), { code: e.code }); }
        Ask.soon();
      }, ctl.signal);
    } catch (e) { if (ctl.signal.aborted) t.note = 'Stopped.'; else if (t.text) t.note = 'The answer was interrupted. Try again.'; else { live = false; t.note = e.code ? e.message : 'The AI is not reachable right now.'; } }
    if (!t.text && !ctl.signal.aborted) {   // the backup: no model, only the site's own data
      try { const a = await answer(q); Object.assign(t, { say: a.say, rows: a.rows, draft: a.text, more: a.more, note: `${t.note || 'The AI chat is off.'} This is a direct lookup in the site's data.` }); }
      catch { t.note = 'The data did not load. Try again.'; t.failed = true; }
    }
    if (!sent(t)) t.failed = true;
    t.busy = false; t.status = ''; if (stop === ctl) stop = null; Ask.paint();
  },
  /** Paint at most once per frame while an answer is arriving. */
  soon() { if (!Ask._due) { Ask._due = true; requestAnimationFrame(() => { Ask._due = false; Ask.paint(); }); } },
  paint(jump = false) {
    const bg = $('.ask-bg'); if (!bg) return; const out = $('.ask-out', bg), low = out.scrollHeight - out.scrollTop - out.clientHeight < 60;
    const row = (r, i, k) => `<li><button type="button" data-t="${k}" data-i="${i}"><span><b>${esc(r.title)}</b>${r.sub ? `<small>${esc(r.sub)}</small>` : ''}</span>${r.right ? `<span class="${r.lead ? 'st' : 'mv'}"${r.lead ? ` data-s="${r.right}"` : ''}>${esc(r.right)}</span>` : ''}</button></li>`;
    out.setAttribute('aria-busy', String(!!stop)); $('[data-new]', bg).hidden = !turns.length; $('form button', bg).textContent = stop ? 'Stop' : 'Ask';
    out.innerHTML = turns.length ? turns.map((t, k) => `<div class="ask-turn"><p class="ask-q">${esc(t.q)}</p>${t.text ? `<div class="ask-a">${toHtml(t.text, t.firms)}</div>` : ''}${t.say ? `<p class="ask-say">${esc(t.say)}</p>` : ''}${t.draft ? `<pre class="dr">${esc(t.draft)}</pre>` : ''}${t.rows?.length ? `<ul class="ask-list">${t.rows.map((r, i) => row(r, i, k)).join('')}</ul>` : ''}${t.more ? `<div><a class="sys-btn sys-btn--secondary sys-btn--sm" href="${esc(t.more.href)}">${esc(t.more.label)}</a></div>` : ''}${t.status ? `<p class="ask-wait">${esc(t.status)}</p>` : ''}${t.note ? `<p class="ask-note">${esc(t.note)}</p>` : ''}</div>`).join('')
      : `<ul class="ask-list">${(Session.role().prompts || []).map(p => `<li><button type="button" data-ask="${esc(p)}"><span><b>${esc(p)}</b></span></button></li>`).join('')}</ul>`;
    if (jump && turns.length) out.lastElementChild.scrollIntoView({ block: 'start' }); else if (low && stop) out.scrollTop = out.scrollHeight;
  },
  async press(e) {
    const b = e.target.closest('button,a'); if (!b) return;
    if (b.tagName === 'A') return $('.ask-bg')._close();
    if (b.dataset.ask) return Ask.run(b.dataset.ask);
    const r = b.dataset.firm ? { lead: Store.byId.get(b.dataset.firm) } : turns[+b.dataset.t]?.rows[+b.dataset.i]; if (!r) return;
    if (r.ask) return Ask.run(r.ask);
    $('.ask-bg')._close(); if (r.lead) (await import('../modules/lead.js?v=20261217k')).openLead(r.lead); else if (r.href) location.hash = App.resolve(r.href).hash;
  },
};
