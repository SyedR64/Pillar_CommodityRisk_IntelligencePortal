/* The line to the AI chat (api/index.py), and the small amount of markdown its answers use.
   Nothing here knows the key: the page asks /api, and the server asks the model. */
import { esc } from './core.js?v=20261217b';

/* The copy on GitHub Pages has no server of its own, so it uses the one next to the main site. */
const BASE = location.hostname.endsWith('github.io') ? 'https://pillar-desk.vercel.app/api' : '/api';
let health = null;
export const Chat = {
  /** Is the AI answering? Asked once per page; a failed check is asked again next time. */
  live() {
    return (health ||= fetch(`${BASE}/health`, { cache: 'no-store', signal: AbortSignal.timeout(8000) }).then(r => r.ok && /json/.test(r.headers.get('content-type') || '') ? r.json() : { live: false }).then(h => !!h.live).catch(() => { health = null; return false; }));
  },
  /** Ask one question. on(event) gets status, firms, text, done and error. Throws when no answer could be started. */
  async ask(body, on, signal) {
    const r = await fetch(`${BASE}/chat`, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body), signal });
    if (!r.ok || !/event-stream/.test(r.headers.get('content-type') || '')) {
      const e = await r.json().catch(() => ({})); throw Object.assign(new Error(e.message || 'The AI is not reachable right now.'), { code: e.code || 'down' });
    }
    const read = r.body.pipeThrough(new TextDecoderStream()).getReader(); let buf = '', ended = false;
    for (;;) {
      const { value, done } = await read.read(); if (done) break;
      buf += value; const parts = buf.split('\n\n'); buf = parts.pop();
      for (const p of parts) if (p.startsWith('data: ')) { const e = JSON.parse(p.slice(6)); ended ||= e.type === 'done' || e.type === 'error'; on(e); }
    }
    if (!ended) on({ type: 'error', code: 'cut', message: 'The answer was interrupted. Try again.' });
  },
};

/** Markdown to HTML. Everything is escaped first, so an answer can never add markup of its own. Names of firms become buttons. */
export function toHtml(md, firms = []) {
  const names = [...new Map(firms.map(f => [f.name, f])).values()].sort((a, b) => b.name.length - a.name.length);
  const find = names.length ? new RegExp(names.map(f => esc(f.name).replace(/[.*+?^${}()|[\]\\]/g, '\\$&')).join('|'), 'g') : null, idOf = new Map(names.map(f => [esc(f.name), f.id]));
  const line = s => { let t = esc(s).replace(/\[([^\]]+)\]\([^)]*\)/g, '$1').replace(/`([^`]+)`/g, '$1').replace(/\*\*(.+?)\*\*/g, '<b>$1</b>').replace(/(^|[\s(])\*([^*\s][^*]*)\*(?=$|[\s).,;:!?])/g, '$1<em>$2</em>');
    return find ? t.replace(find, n => `<button type="button" class="ask-firm" data-firm="${esc(idOf.get(n))}">${n}</button>`) : t; };
  const out = [], L = md.replace(/\r/g, '').split('\n'); let i = 0;
  const cells = s => s.trim().replace(/^\||\|$/g, '').split('|').map(c => c.trim()), bullet = /^\s*[-*•]\s+/, number = /^\s*\d{1,2}[.)]\s+/;
  while (i < L.length) {
    const s = L[i];
    if (!s.trim()) { i++; continue; }
    if (/^\s*\|/.test(s) && /^\s*\|?[\s:|-]+\|[\s:|-]*$/.test(L[i + 1] || '')) {
      const head = cells(s), rows = []; i += 2; while (i < L.length && /^\s*\|/.test(L[i])) rows.push(cells(L[i++]));
      out.push(`<div class="ask-table"><table><thead><tr>${head.map(c => `<th>${line(c)}</th>`).join('')}</tr></thead><tbody>${rows.map(r => `<tr>${r.map(c => `<td>${line(c)}</td>`).join('')}</tr>`).join('')}</tbody></table></div>`); continue;
    }
    const kind = bullet.test(s) ? bullet : number.test(s) ? number : null;
    if (kind) {
      const tag = kind === bullet ? 'ul' : 'ol', items = [], start = tag === 'ol' ? parseInt(s, 10) : 1;
      while (i < L.length && (kind.test(L[i]) || (/^\s{2,}\S/.test(L[i]) && items.length))) { if (kind.test(L[i])) items.push(line(L[i].replace(kind, ''))); else items[items.length - 1] += `<br>${line(L[i].trim().replace(bullet, ''))}`; i++; }
      out.push(`<${tag}${start > 1 ? ` start="${start}"` : ''}>${items.map(x => `<li>${x}</li>`).join('')}</${tag}>`); continue;
    }
    if (/^\s*([-*_])\1{2,}\s*$/.test(s)) { i++; continue; }
    const h = /^#{1,6}\s+(.*)/.exec(s); if (h) { out.push(`<p><b>${line(h[1].replace(/\*\*/g, ''))}</b></p>`); i++; continue; }
    const para = []; while (i < L.length && L[i].trim() && !bullet.test(L[i]) && !number.test(L[i]) && !/^\s*\|/.test(L[i]) && !/^#{1,6}\s/.test(L[i])) para.push(line(L[i++].replace(/^>\s?/, '')));
    if (para.length) out.push(`<p>${para.join('<br>')}</p>`); else { out.push(`<p>${line(L[i++])}</p>`); }
  }
  return out.join('');
}
