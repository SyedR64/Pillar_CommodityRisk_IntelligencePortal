"""US federal awards for metal goods and coffee, newest first, from USAspending (no key): python3 -I us_awards.py OUT.json [days]
The government's own product code says what was bought, so the material is a fact even when the description is vague.
Civilian awards show up within days. Defense awards are held back about 90 days by rule, so few appear."""
import datetime as dt, json, re, sys, time, urllib.request
OUT, DAYS = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 45
TODAY = dt.date.today()
PSC = {'9505': ('Steel', 'steel wire'), '9510': ('Steel', 'steel bar and rod'), '9515': ('Steel', 'steel plate, sheet and strip'), '9520': ('Steel', 'structural steel shapes'),
       '9525': ('Mixed metals', 'non-ferrous metal wire'), '9530': ('Mixed metals', 'non-ferrous metal bar and rod'), '9535': ('Mixed metals', 'non-ferrous metal plate, sheet and strip'),
       '9540': ('Mixed metals', 'non-ferrous structural shapes'), '9545': ('Mixed metals', 'specialty alloy plate, sheet and wire'), '9640': ('Steel', 'primary iron and steel'),
       '9650': ('Mixed metals', 'refined non-ferrous metal'), '9630': ('Mixed metals', 'alloying metal'), '6145': ('Mixed metals', 'electrical wire and cable'), '4710': ('Mixed metals', 'pipe, tube and rigid tubing'),
       '5660': ('Steel', 'fencing and gates'), '5440': ('Steel', 'scaffolding and steel forms'), '5410': ('Steel', 'prefabricated buildings'), '5450': ('Steel', 'prefabricated structures'), '5680': ('Mixed metals', 'metal building materials'),
       '6150': ('Mixed metals', 'power cable and distribution equipment'), '8955': ('Coffee', 'coffee and tea')}
NAMED = [('Aluminum', r'alumin'), ('Copper', r'\bcopper\b'), ('Steel', r'\bsteel\b|\brebar\b'), ('Nickel', r'\bnickel\b|inconel|monel'), ('Zinc', r'\bzinc\b'), ('Tin', r'\btin\b|solder'), ('Coffee', r'\bcoffee\b')]
MAYBE = {'5410', '5450', '5440', '5660', '5680', '4710', '6150'}   # codes wide enough to hold plastic or wood: keep only when the text names the metal
def post(body):
    r = urllib.request.Request('https://api.usaspending.gov/api/v2/search/spending_by_award/', data=json.dumps(body).encode(), headers={'Content-Type': 'application/json', 'User-Agent': 'commodity-signals/1.0'})
    return json.load(urllib.request.urlopen(r, timeout=40))
rows, seen = [], set()
for code, (com, goods) in PSC.items():
    for page in (1, 2):
        try:
            d = post({'filters': {'award_type_codes': ['A', 'B', 'C', 'D'], 'psc_codes': [code], 'time_period': [{'start_date': (TODAY - dt.timedelta(DAYS)).isoformat(), 'end_date': TODAY.isoformat(), 'date_type': 'new_awards_only'}]},
                      'fields': ['Award ID', 'Recipient Name', 'Award Amount', 'Description', 'Base Obligation Date', 'Start Date', 'Awarding Agency', 'Awarding Sub Agency', 'Last Modified Date', 'Recipient Location', 'generated_internal_id'], 'sort': 'Award Amount', 'order': 'desc', 'limit': 100, 'page': page})
        except Exception as e: print(code, 'failed', e); break
        for x in d['results']:
            text, name, date = re.sub(r'\s+', ' ', x.get('Description') or ''), x.get('Recipient Name') or '', (x.get('Base Obligation Date') or '')[:10]
            named = [c for c, p in NAMED if re.search(p, text, re.I)]
            if not date or not name or re.search(r'REDACTED|MISCELLANEOUS FOREIGN', name) or (code in MAYBE and not named) or (x.get('Award Amount') or 0) < 5000 or x['generated_internal_id'] in seen: continue
            if re.search(r'plastic|pvc|fiber optic|fibre|wood|fuel surcharge|valve|renewal|\bdie\b|coded wire|for signs', text, re.I): continue
            seen.add(x['generated_internal_id']); loc = x.get('Recipient Location') or {}; who = x.get('Awarding Sub Agency') or x.get('Awarding Agency') or 'a federal agency'
            rows.append({'company': name, 'country': {'UNITED STATES': 'United States', 'CANADA': 'Canada'}.get((loc.get('country_name') or 'UNITED STATES').upper(), (loc.get('country_name') or '').title()), 'region': loc.get('state_code') or '', 'city': (loc.get('city_name') or '').title(), 'date': date,
                         'published': (x.get('Last Modified Date') or '')[:10], 'commodity': named[0] if len(named) == 1 else com, 'what': f"Won a ${x['Award Amount']:,.0f} order for {f'goods made of {named[0].lower()}' if code in MAYBE else goods} from the {who.replace('Federal Prison Industries / Unicor', 'federal prison factories')}", 'detail': text[:200], 'usd': x['Award Amount'],
                         'source': 'USAspending', 'url': 'https://www.usaspending.gov/award/' + x['generated_internal_id'], 'kind': 'contract'})
        if not d['page_metadata'].get('hasNext'): break
        time.sleep(.2)
rows.sort(key=lambda r: r['date'], reverse=True); json.dump(rows, open(OUT, 'w'), indent=1); print(len(rows), 'awards,', rows[0]['date'] if rows else '-', 'newest')
