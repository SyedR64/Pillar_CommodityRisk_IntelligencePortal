"""Steel price indexes, added to data/prices.json and to the steel firms they fit: python3 -I build/load_steel.py   (run after build_leads.py)
US: Bureau of Labor Statistics, producer prices for steel mill products (WPU1017). UK: Office for National Statistics, import prices for basic iron and steel (ERTT).
An index shows how far a price moved, never a price per ton, so no dollar figure is made from it. A firm gets the index of its own country or none:
the two markets move apart. Scrap has no index here. The newest months are first estimates and get revised, so run this again each month."""
import json, math, re, urllib.request
from pathlib import Path
D = Path(__file__).resolve().parent.parent / 'data'; UA = {'User-Agent': 'commodity-signals/1.0', 'Content-Type': 'application/json'}; SHOCK = .15
def get(u, body=None): return json.load(urllib.request.urlopen(urllib.request.Request(u, data=body and json.dumps(body).encode(), headers=UA), timeout=40))
def us():
    d = get('https://api.bls.gov/publicAPI/v1/timeseries/data/WPU1017')
    if d['status'] != 'REQUEST_SUCCEEDED': raise SystemExit(d)
    return sorted((f"{x['year']}-{x['period'][1:]}", float(x['value'])) for x in d['Results']['series'][0]['data'] if x['period'] != 'M13')   # M13 is the year's average
def uk():
    mon = 'JAN FEB MAR APR MAY JUN JUL AUG SEP OCT NOV DEC'.split(); d = get('https://www.ons.gov.uk/economy/inflationandpriceindices/timeseries/ertt/ppi/data')
    return sorted((f"{x['date'][:4]}-{mon.index(x['date'][5:]) + 1:02d}", float(x['value'])) for x in d['months'])
def entry(s, by, url):
    s = s[-37:]; v = [p for _, p in s]
    for a, b in zip(s, s[1:]):
        (y, m), (Y, M) = (map(int, a[0].split('-')), map(int, b[0].split('-')))
        if (Y - y) * 12 + M - m != 1: raise SystemExit(f'a month is missing after {a[0]}')
    lr = [math.log(v[i] / v[i - 1]) for i in range(len(v) - 12, len(v))]; mu = sum(lr) / 12
    return {'unit': 'index', 'last': v[-1], 'month': s[-1][0], 'chg3': v[-1] / v[-4] - 1, 'chg12': v[-1] / v[-13] - 1, 'vol12': math.sqrt(sum((x - mu) ** 2 for x in lr) / 11) * math.sqrt(12),
            'hi12': max(v[-12:]), 'lo12': min(v[-12:]), 'by': by, 'url': url, 'series': [[m, round(p, 2)] for m, p in s]}
new = {'Steel, US': entry(us(), 'US Bureau of Labor Statistics', 'https://data.bls.gov/timeseries/WPU1017'), 'Steel, UK': entry(uk(), 'UK Office for National Statistics', 'https://www.ons.gov.uk/economy/inflationandpriceindices/timeseries/ertt/ppi')}
P = json.load(open(D / 'prices.json')); P['prices'].update(new); json.dump(P, open(D / 'prices.json', 'w'), separators=(',', ':'))
L = json.load(open(D / 'leads.json', encoding='utf-8')); c = {k: i for i, k in enumerate(L['cols'])}; n = {}
for r in L['rows']:
    if r[c['com']] != 'Steel': continue
    k = {'United States': 'Steel, US', 'United Kingdom': 'Steel, UK'}.get(r[c['country']]); r[c['price']] = k if k and not all(re.search('scrap$', f, re.I) for f in r[c['forms']]) else None
    n[r[c['price']]] = n.get(r[c['price']], 0) + 1
json.dump(L, open(D / 'leads.json', 'w', encoding='utf-8'), ensure_ascii=False, separators=(',', ':'))
for k, p in new.items(): print(k, p['month'], f"{p['chg3']:+.1%} in three months, {p['chg12']:+.1%} in a year", 'SHOCK: statuses need build_leads.py' if abs(p['chg3']) >= SHOCK else '')
print('steel firms by index', n)
