"""Firms asking for, or granted, relief on imported metal: foreign-trade-zone production notices in the Federal Register (no key, every business day).
python3 -I trade.py OUT.json [days]. The notice names the firm, the town, what it makes and what it brings in."""
import datetime as dt, json, re, sys, time, urllib.parse, urllib.request
from pathlib import Path
OUT, DAYS = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 90
CACHE = Path(OUT).resolve().parent / 'notices'; CACHE.mkdir(exist_ok=True)
TODAY = dt.date.today(); UA = {'User-Agent': 'commodity-signals/1.0'}
def get(u):
    for wait in (5, 20, 60, 0):   # a notice that will not load must stop the run, not vanish from the list
        try: return urllib.request.urlopen(urllib.request.Request(u, headers=UA), timeout=40).read().decode('utf-8', 'replace')
        except Exception:
            if not wait: raise
            time.sleep(wait)
NAMED = [('Aluminum', r'alumin'), ('Copper', r'\bcopper\b|\bbrass\b'), ('Steel', r'\bsteel\b|galvaniz'), ('Battery metals', r'lithium|cobalt|cathode active'), ('Nickel', r'\bnickel\b'), ('Coffee', r'\bcoffee\b'), ('Mixed metals', r'titanium|\bmetal\b|tungsten|magnet')]
docs, page = [], 1
while page < 6:
    q = [('conditions[term]', '"foreign-trade zone"'), ('conditions[publication_date][gte]', (TODAY - dt.timedelta(DAYS)).isoformat()), ('conditions[type][]', 'NOTICE'), ('conditions[agencies][]', 'foreign-trade-zones-board'), ('per_page', 100), ('page', page), ('order', 'newest')] + [('fields[]', f) for f in ('title', 'publication_date', 'html_url', 'raw_text_url')]
    d = json.loads(get('https://www.federalregister.gov/api/v1/documents.json?' + urllib.parse.urlencode(q))); docs += d.get('results', [])
    if page >= d.get('total_pages', 1): break
    page += 1
rows = []
for x in docs:
    t = re.sub(r'\s+', ' ', x['title']); p = [s.strip() for s in t.split(';')]
    if not re.search(r'production activity', t, re.I): continue
    firm = next((s for s in p if re.search(r'\b(Inc|LLC|L\.L\.C|Corp|Corporation|Company|Co|Ltd|LP|L\.P|Limited|USA|America|Industries|GmbH)\b', s) and not re.search(r'Foreign-Trade Zone|Notification|Authorization', s, re.I)), None)
    m = re.search(r'Activity,?;? ([^;]+?)(?:;|$)', t); firm = firm or (m and m[1])
    made = next((s for s in p if re.match(r'\(?(?!Notification|Authorization|Foreign)', s) and s != firm and s.startswith('(')), '').strip('() ')
    if not firm: continue
    made = made or ((re.search(r'\(([^)]+)\)', firm) or ['', ''])[1]); firm = re.sub(r'\s*\([^)]*\)', '', firm).strip(' ,;')
    keep = CACHE / re.sub(r'\W+', '_', x['raw_text_url'].split('/full_text/')[-1])   # a published notice never changes, so fetch each one once
    if not keep.exists(): keep.write_text(get(x['raw_text_url']), encoding='utf-8'); time.sleep(1.5)
    body = re.sub(r'\s+', ' ', re.sub(r'<[^>]+>', ' ', keep.read_text(encoding='utf-8')))
    mats = re.search(r'(?:foreign-status materials?(?: and |/)components? include|materials?/components? include|components? and materials?.{0,40}?include)s?:? ?(.{10,1200}?)(?:\(duty rate|\. The request)', body, re.I)
    inputs = mats[1] if mats else ''; hit = [c for c, pat in NAMED if re.search(pat, f'{inputs} {made} {firm}', re.I)]
    if not hit: print('no metal seen:', x['publication_date'], firm, '|', made); continue
    com = hit[0] if len([h for h in hit if h != 'Mixed metals']) == 1 else ('Mixed metals' if len(hit) > 1 else hit[0])
    city = next((s for s in p[::-1] if re.search(r', [A-Z][a-z]+(?: [A-Z][a-z]+)?$', s) and not re.search(r'Zone|Inc|LLC', s)), ''); town, _, st = city.rpartition(', ')
    ok = re.search(r'Authorization', t, re.I); use = {'Mixed metals': 'metals', 'Battery metals': 'battery materials'}.get(com, com.lower()) if any(re.search(pat, inputs, re.I) for _, pat in NAMED) else 'materials'   # name the metal only when the notice lists it as an input
    rows.append({'company': firm, 'country': 'United States', 'region': st, 'city': town.split(' and ')[0][:40], 'date': x['publication_date'], 'published': x['publication_date'], 'commodity': com, 'detail': inputs[:300], 'made': made, 'usd': None, 'source': 'Federal Register', 'url': x['html_url'], 'kind': 'trade',
                 'what': (f"Got approval to bring in {use} duty-deferred" if ok else f"Asked the US for duty relief on imported {use}") + (f" used to make {made.lower()}" if made else '')})
json.dump(rows, open(OUT, 'w', encoding='utf-8'), ensure_ascii=False, indent=1); print(len(docs), 'notices,', len(rows), 'kept')
for r in rows: print(r['date'], r['company'], '|', r['commodity'], '|', r['what'], '|', r['city'], r['region'], '|', r['detail'][:110])
