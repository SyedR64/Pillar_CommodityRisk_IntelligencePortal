"""Merge dated company events into data/signals.json: python3 -I build/merge_signals.py FOLDER [YYYY-MM-DD]
FOLDER holds one JSON list per source. A row is kept only if it has a company, a real date, a commodity we track and a link."""
import collections, datetime as dt, json, re, sys
from pathlib import Path
ROOT = Path(__file__).resolve().parent.parent; D = Path(sys.argv[1]); TODAY = dt.date.fromisoformat(sys.argv[2]) if len(sys.argv) > 2 else dt.date.today()
FILES = ['us_awards', 'world_awards', 'sec', 'trade', 'news', 'plants']; KEEP = 90
COM = {'Aluminum', 'Copper', 'Nickel', 'Zinc', 'Lead', 'Tin', 'Steel', 'Precious metals', 'Battery metals', 'Mixed metals', 'Coffee'}
KIND = {'contract', 'filing', 'trade', 'news', 'permit', 'recall', 'inspection', 'licence', 'job', 'shipment'}
LEGAL = r'\b(LTD|LIMITED|PLC|LLP|LLC|INC|INCORPORATED|CORP|CORPORATION|CO|COMPANY|PTE|GMBH|BV|SA|SRL|SPA|THE)\b'
norm = lambda s: re.sub(r'[^A-Z0-9]+', '', re.sub(LEGAL, ' ', str(s or '').upper().replace('&', ' AND ').replace('.', '')))
L = json.load(open(ROOT / 'data/leads.json')); ci = {c: i for i, c in enumerate(L['cols'])}; known = collections.defaultdict(list)
for r in L['rows']: known[norm(r[ci['name']])].append((r[ci['id']], r[ci['country']]))
DROP = {l.split('#')[0].strip() for l in open(ROOT / 'build/signals/drop.txt', encoding='utf-8')} - {''}   # links, or 'Company name | link', found wrong by a reader
def clean(s, n=240): return re.sub(r'\s+', ' ', str(s or '')).strip()[:n]
def day(s):
    try: return dt.date.fromisoformat(str(s)[:10])
    except ValueError: return None
out, drop = {}, collections.Counter()
for f in FILES:
    p = D / f'{f}.json'
    if not p.exists(): print('missing', f); continue
    for x in json.load(open(p, encoding='utf-8')):
        name, d, com, url, kind = clean(x.get('company'), 120), day(x.get('date')), x.get('commodity'), str(x.get('url') or ''), x.get('kind')
        why = ('blocked' if url in DROP or f'{name} | {url}' in DROP else 'no company' if len(norm(name)) < 3 else 'bad date' if not d or d > TODAY else 'too old' if (TODAY - d).days > KEEP else 'other commodity' if com not in COM else 'bad kind' if kind not in KIND
               else 'no link' if not re.match(r'https?://[^\s"<>]+$', url) else 'contact details' if re.search(r'\S+@\S+\.\w+|\(\d{3}\) ?\d{3}-\d{4}', clean(x.get('what'))) else 'no text' if not clean(x.get('what')) else None)
        if why: drop[f'{f}: {why}'] += 1; continue
        usd = x.get('usd'); usd = float(usd) if isinstance(usd, (int, float)) and usd > 0 else None; pub = day(x.get('published'))
        hit = [i for i, c in known.get(norm(name), []) if not x.get('country') or not c or c == x['country']]; key = (norm(name), kind, com, d.isoformat() if kind != 'contract' else (d.isoformat(), usd, x.get('value')))
        if key in out: drop[f'{f}: repeat'] += 1; continue
        if name.isupper(): name = re.sub(r"[A-Za-z]+('[A-Za-z]+)?", lambda m: m[0] if m[0] in {'LLC', 'USA', 'US', 'II', 'III', 'SA', 'BV', 'GMBH', 'LP', 'LLP'} else m[0].capitalize(), name)
        name = re.sub(r'\b(Llc|Usa|Pmx|Ati|Lp|Pvc|Sa)\b', lambda m: m[0].upper(), name)
        out[key] = {'name': name, 'country': clean(x.get('country'), 40), 'region': clean(x.get('region'), 60), 'city': clean(x.get('city'), 60).title() if clean(x.get('city')).isupper() else clean(x.get('city'), 60), 'date': d.isoformat(),
                    'pub': pub.isoformat() if pub and pub <= TODAY else None, 'com': com, 'what': clean(x.get('what')).rstrip('.') + '.', 'usd': usd, 'value': clean(x.get('value'), 40) or None, 'source': clean(x.get('source'), 80), 'url': url, 'kind': kind, 'lead': hit[0] if len(hit) == 1 else None}
R = sorted(out.values(), key=lambda r: (r['date'], r['kind'] in ('news', 'trade', 'contract'), r['name']), reverse=True); n = collections.Counter()
for r in R:
    b = re.sub(r'[^a-z0-9]+', '-', r['name'].lower()).strip('-')[:40]; r['co'] = r['lead'] or 'sig-' + b; n[r['co']] += 1; r['id'] = f"{r['co']}-{n[r['co']]}"
json.dump({'checked': TODAY.isoformat(), 'items': R}, open(ROOT / 'data/signals.json', 'w', encoding='utf-8'), ensure_ascii=False, separators=(',', ':'))
age = lambda r: (TODAY - dt.date.fromisoformat(r['date'])).days
print(len(R), 'events at', len({r['co'] for r in R}), 'firms | last 2 days', sum(age(r) <= 2 for r in R), '| last 7', sum(age(r) <= 7 for r in R), '| last 30', sum(age(r) <= 30 for r in R), '| already leads', sum(bool(r['lead']) for r in R))
print('by kind', dict(collections.Counter(r['kind'] for r in R)), '\nby commodity', dict(collections.Counter(r['com'] for r in R)), '\nby country', dict(collections.Counter(r['country'] for r in R).most_common(12)), '\ndropped', dict(drop))
