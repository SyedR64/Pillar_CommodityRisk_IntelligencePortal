"""Clean each source's raw rows before the merge: python3 -I tidy.py FOLDER. Rules here came from reading every row by hand."""
import collections, json, re, sys
from pathlib import Path
D = Path(sys.argv[1]); HERE = Path(__file__).resolve().parent; load = lambda n: json.load(open(D / n, encoding='utf-8')) if (D / n).exists() else []
def save(n, R): json.dump(R, open(D / n, 'w', encoding='utf-8'), ensure_ascii=False, indent=1); print(n, len(R))
# European awards. Where one notice has several winners, the feed lists names and countries in different orders, so the country cannot be trusted.
W = load('world_raw.json'); where = collections.defaultdict(set); many = collections.Counter(x['url'] for x in W); out = []
for x in W: where[x['url']].add(x['country'])
for x in W:
    num = re.match(r'([\d.]+)', str(x.get('value') or '')); name = re.sub(r'^DE_', '', x['company']).strip()
    if re.search(r'[Ѐ-ӿ]', name + x['what']) or re.search(r'vanadium|cable ducts|cable accessories|miscellaneous structures|parts of structures', x['what']) or (num and float(num[1]) < 20000): continue
    if many[x['url']] > 1:
        x['value'] = None   # the figure is for the whole notice, not this winner
        if len(where[x['url']]) > 1: x['country'], x['city'] = '', ''
    what = x['what'].replace('call-offs', 'orders').replace('Won contract', 'Won a contract').replace('structural products and parts except prefabricated buildings', 'structural steel')
    buyer = what.rpartition(' to ')[2]; what = re.sub(r' S\.A\. w Bogdance| – Geschäftsbereich.*| \(Bukr.*| Zártkörűen.*| Konzernleitung.*|, podjetje za.*|Junta de Gobierno Local de Ayuntamiento', lambda m: ' S.A.' if 'Bogdance' in m[0] else 'the town of' if 'Junta' in m[0] else '', what)
    out.append({**x, 'company': name, 'region': '', 'what': what, 'source': 'EU tenders (TED)', 'kind': 'contract'})
save('world_awards.json', out)
# Chicago and Oregon. A city licence may be a renewal, so say so. Keep makers, scrap dealers and roasters; a new one-person workshop is too thin a reason to call.
KEEP_NEW = r'charlotte pipe|integrity steel'; out = []
for x in load('plants_raw.json'):
    w = x['what']
    if x['kind'] == 'recall': x['what'] = 'Recalled a food product that contains coffee'; x['source'] = 'FDA recalls'
    elif 'Oregon' in w:
        if not re.search(KEEP_NEW, x['company'], re.I): continue
        x['what'], x['source'] = 'Registered to do business in Oregon', 'Oregon business register'
    else:
        kind = (re.search(r"'([^']+)'", w) or ['', ''])[1]
        if kind not in ('Manufacturing Establishments', 'Regulated Business License') and not re.search(r'roaster', x['company'], re.I): continue
        x['what'] = f"Was issued a Chicago {'manufacturing' if 'Manufact' in kind else 'scrap dealer' if re.search('scrap', x['company'], re.I) else 'food business'} licence, new or renewed"; x['source'] = 'Chicago business licences'
    out.append(x)
save('plants.json', out)
# US awards: one row per firm, buyer, goods and week.
best = {}
for x in load('us_raw.json'):
    if x['usd'] < 15000: continue
    k = (x['company'], x['what'].partition('order for')[2], x['date'][:8] + str(int(x['date'][8:]) // 8))
    if k not in best or x['usd'] > best[k]['usd']: best[k] = x
save('us_awards.json', list(best.values()))
SKIP_TRADE = r'huali|world wide technology|infinera|rochester electronics|kerrville'; seen = {}
for x in load('trade_raw.json'):
    if not re.search(SKIP_TRADE, x['company'], re.I): seen.setdefault((x['company'], x['made']), x)
save('trade.json', list(seen.values()))
LEGAL = {'L.p.': 'LP'}; S = load('sec_raw.json'); out = []
for x in S:
    if x['sic'][:2] in {'48', '49'} or x['company'].startswith('DEFSEC'): continue
    x['what'] = x['what'].replace('talks about', 'mentions'); m = re.match(r'(.*), (Ontario|Quebec), Can', x['city'])
    if m: x['city'], x['country'] = m[1], 'Canada'
    for key, c in {'Taipei': 'Taiwan', 'Santiago': 'Chile', 'BRP Inc': 'Canada', 'DIRTT': 'Canada', 'KELSO': 'Canada'}.items():
        if key in x['city'] or x['company'].startswith(key): x['country'] = c; x['city'] = x['city'].replace(' Chile', '').replace(' City', '')
    if x['company'].isupper(): x['company'] = x['company'].title()
    out.append(x)
save('sec.json', out)
save('news.json', json.load(open(HERE / 'news_picks.json', encoding='utf-8')))   # chosen and read by hand
