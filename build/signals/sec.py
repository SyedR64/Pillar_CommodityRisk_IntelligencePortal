"""Companies that told investors about a metal or coffee cost, from SEC full-text search (no key): python3 -I sec.py OUT.json [days]
The search matches exact phrases, so a hit means those words are in that filing. Only the public search is used; filings are linked, not opened.
Miners, metal producers, banks and funds are dropped by the SEC's own industry code: they sell the metal or finance it."""
import datetime as dt, json, re, sys, time, urllib.parse, urllib.request
OUT, DAYS = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 45
TODAY = dt.date.today(); START = (TODAY - dt.timedelta(DAYS)).isoformat()
METAL = {'Aluminum': 'aluminum', 'Copper': 'copper', 'Steel': 'steel', 'Nickel': 'nickel', 'Zinc': 'zinc', 'Coffee': 'coffee', 'Tin': 'tin', 'Precious metals': 'silver'}
SHAPES = ['higher {} costs', 'higher {} prices', 'increased {} costs', 'increase in {} prices', 'increases in {} prices', '{} price volatility', '{} tariffs', 'tariffs on {}', 'cost of {}', 'price of {}', 'rising {} prices']
EXTRA = {'Coffee': ['green coffee costs', 'higher green coffee', 'green coffee prices', 'green coffee inventory'], 'Steel': ['steel and aluminum tariffs', 'tariffs on steel and aluminum'], 'Copper': ['copper prices'], 'Aluminum': ['aluminum prices', 'midwest premium']}
FORMS = {'10-Q': 'quarterly report', '10-K': 'annual report', '8-K': 'market update', '20-F': 'annual report', '6-K': 'market update'}
def skip(sic):
    s = str(sic or ''); return not s or s[:2] in {'10', '12', '13', '14', '60', '61', '62', '63', '64', '65', '67'} or s[:3] in {'331', '333', '334'} or s in {'3350', '5051', '5090', '5094', '6221', '6770', '8880', '9995'}
def ask(q, start=0):
    u = 'https://efts.sec.gov/LATEST/search-index?' + urllib.parse.urlencode({'q': f'"{q}"', 'forms': ','.join(FORMS), 'dateRange': 'custom', 'startdt': START, 'enddt': TODAY.isoformat(), 'from': start})
    return json.load(urllib.request.urlopen(urllib.request.Request(u, headers={'User-Agent': 'commodity-signals/1.0', 'Accept': 'application/json'}), timeout=30))
found, misses = {}, 0
for com, word in METAL.items():
    for ph in [s.format(word) for s in (SHAPES if com not in ('Tin', 'Precious metals') else SHAPES[:5])] + EXTRA.get(com, []):
        try: hits = ask(ph)['hits']['hits']
        except Exception as e: misses += 1; print('miss', ph, e); continue
        for h in hits:
            s = h['_source']; sic = (s.get('sics') or [''])[0]; form = (s.get('root_forms') or [s.get('form') or ''])[0]
            if skip(sic) or form not in FORMS: continue
            name = re.sub(r'\s*\((?:[A-Z0-9.,\- ]+)\)\s*\(CIK.*|\s*\(CIK.*', '', s['display_names'][0]).strip(); name = re.sub(r'\s*/[A-Z]{2,3}/?$', '', name)
            cik, acc, loc = s['ciks'][0].lstrip('0'), s['adsh'], (s.get('biz_locations') or [''])[0]; city, _, st = loc.rpartition(', ')
            k = (cik, com); r = found.get(k)
            if r and r['date'] >= s['file_date']:
                if r['date'] == s['file_date'] and ph not in r['evidence']: r['evidence'].append(ph)
                continue
            us = bool(re.fullmatch(r'[A-Z]{2}', st or ''))
            found[k] = {'company': name, 'country': 'United States' if us else '', 'region': st if us else '', 'city': city, 'date': s['file_date'], 'published': s['file_date'], 'commodity': com, 'form': form, 'evidence': [ph], 'usd': None, 'source': 'SEC filings',
                        'url': f"https://www.sec.gov/Archives/edgar/data/{cik}/{acc.replace('-', '')}/{h['_id'].split(':')[1]}", 'kind': 'filing', 'sic': sic}
        time.sleep(.15)
rows = []
for r in found.values():
    best = sorted(r['evidence'], key=lambda p: (p.startswith(('cost of', 'price of')), p.endswith('prices') and len(p.split()) == 2, len(p)))[0]
    if best.startswith(('cost of', 'price of')): continue   # too loose on its own: often one item in a long list of risks
    r['what'] = f"Its {FORMS[r['form']]} to investors talks about “{best}”" + (', the US add-on to the aluminum price' if best == 'midwest premium' else ''); rows.append(r)
rows.sort(key=lambda r: r['date'], reverse=True); json.dump(rows, open(OUT, 'w', encoding='utf-8'), ensure_ascii=False, indent=1); print(len(rows), 'filings at', len({r['company'] for r in rows}), 'firms, newest', rows[0]['date'] if rows else '-', '| searches that failed', misses)
