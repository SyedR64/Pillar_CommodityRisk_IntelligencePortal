"""US metal firms named in final EPA penalty orders since 2022.
python build/load_epa.py CASE_ZIP WORK_DIR   CASE_ZIP is case_downloads.zip from https://echo.epa.gov/tools/data-downloads
Writes WORK_DIR/epa.json. PICK is chosen by hand, by case number: firms that buy metal. Left out: producers and majors with a
trading desk, plants known to have closed, and other trades filed under metal codes (glass, oil, car salvage, transformers)."""
import collections, csv, io, json, re, sys, zipfile
R, W, F, M = 'Recycler', 'Wire, tube or extrusion maker', 'Foundry or forge', 'Metal merchant or stockist'
SCRAP = ('Mixed metals', R)
PICK = [(('05-2023-5035', '05-2022-3418'), 'Trialco Aluminum LLC', 'Aluminum', R), (('05-2025-5034',), 'Wieland Rolled Products North America', 'Copper', W),
        (('05-2020-5028',), 'Derichebourg Recycling USA', *SCRAP), (('02-2021-0012',), 'Upstate Shredding LLC', *SCRAP), (('05-2023-5001',), 'Northern Metals LLC', *SCRAP),
        (('08-2026-0252', '08-2027-0003'), 'Rocky Mountain Steel', 'Steel', ''), (('05-2023-5065',), 'Rollex Corp', 'Aluminum', ''), (('HQ-2023-5006',), 'RSCC Wire & Cable LLC', 'Copper', W),
        (('05-2024-5014',), 'S&S Metal Recyclers', *SCRAP), (('05-2024-5033',), 'Andersen Sales and Salvage', *SCRAP), (('05-2024-5030',), 'Western Scrap Processing Co', *SCRAP),
        (('05-2024-5024',), 'Garden Street Iron & Metal', *SCRAP), (('05-2024-5034',), 'Metro Metals Northwest, Inc', *SCRAP), (('05-2023-5059',), 'Dem-Con Metal Recycling', *SCRAP),
        (('07-2025-0117',), 'AllMetal Recycling, LLC', *SCRAP), (('05-2024-0312',), 'McDonald Steel Corporation', 'Steel', W), (('05-2023-7808',), 'Fritz Products Inc', 'Aluminum', R),
        (('03-2023-0120', '03-2023-0030'), 'Chemalloy Company, LLC', 'Mixed metals', M), (('05-2026-5004',), 'Becker Iron and Metal, Inc', *SCRAP), (('05-2022-5046',), 'Niagara LaSalle Corp', 'Steel', W),
        (('10-2024-0121',), 'North Star Casteel Products Inc', 'Steel', F), (('10-2025-0127',), 'Walla Walla Foundry', 'Mixed metals', F), (('05-2027-5001',), 'MacLean Power Systems Mankato LLC', 'Steel', F),
        (('05-2019-5002',), 'R. J. Torching', *SCRAP), (('05-2026-5024',), 'Heidtman Steel Products Inc', 'Steel', M), (('09-2026-3524',), 'TST Inc', 'Aluminum', R), (('06-2023-0562',), 'Welspun Tubular LLC', 'Steel', W),
        (('07-2025-0223', '05-2024-5044'), 'Alter Trading Corporation', *SCRAP), (('05-2025-5041',), 'NACME Steel Processing LLC', 'Steel', M), (('05-2024-7812',), 'Gopher Resource, LLC', 'Lead', R),
        (('04-2024-2006',), 'Bharat Forge PMT Technologie, LLC', 'Steel', F), (('03-2023-0055',), 'United Iron & Metal, LLC', *SCRAP), (('02-2024-9106',), 'VDM Metals USA, LLC', 'Nickel', M),
        (('03-2026-0115',), 'Real Alloy Recycling, LLC', 'Aluminum', R), (('02-2022-1206',), 'Brooklyn Resource Recovery Inc', *SCRAP), (('05-2025-2029',), 'Metalico Youngstown, Inc', *SCRAP),
        (('04-2024-6200',), 'Eureka Foundry Company', 'Steel', F), (('03-2024-0001',), 'Berg Brothers Recycling, Inc', *SCRAP), (('01-2022-2016', '01-2026-1010'), 'A&E Metal Recycling and Packaging, LLC', *SCRAP),
        (('04-2023-0307',), 'Southern Cast Inc', 'Steel', F), (('05-2022-9912',), 'Wheatland Tube LLC', 'Steel', W), (('01-2022-2003',), 'New England Wire Technologies Corp', 'Copper', W),
        (('03-2025-0058',), 'Shemas Iron Works', *SCRAP), (('05-2024-9930',), 'Allied Tube & Conduit Corporation', 'Steel', W), (('07-2024-0123',), 'Deeter Foundry', 'Steel', F), (('06-2024-0501',), 'Tonkawa Foundry Inc', 'Steel', F),
        (('01-2023-2005',), 'Excel Recycling Inc', *SCRAP), (('05-2025-9917',), 'Madison-Kipp Corporation', 'Aluminum', F), (('03-2025-0037',), 'Pyromet LLC', 'Precious metals', 'Refiner or bullion dealer'),
        (('03-2025-0004',), 'Huntington Plating, Inc', 'Nickel', 'Galvanizer or plater'), (('01-2023-2001',), 'Scrap It Inc', *SCRAP), (('09-2025-1504',), 'MI Metals', 'Aluminum', W),
        (('03-2026-0030',), 'Joy Recycling, LLC', *SCRAP), (('06-2026-0910',), 'Texas Port Recycling', *SCRAP)]
LAW = {'CAA': 'air', 'CWA': 'water', 'RCRA': 'hazardous waste', 'EPCRA': 'chemical reporting', 'TSCA': 'chemical safety', 'CERCLA': 'spill reporting'}
Z = zipfile.ZipFile(sys.argv[1])
def rows(n): return csv.DictReader(x.replace('\0', '') for x in io.TextIOWrapper(Z.open(n), encoding='utf-8', errors='replace'))
want = {c for p in PICK for c in p[0]}; site, orders = {}, collections.defaultdict(dict)
for r in rows('CASE_FACILITIES.csv'):
    if r['CASE_NUMBER'] in want: site.setdefault(r['CASE_NUMBER'], r)
for r in rows('CASE_ENFORCEMENT_CONCLUSIONS.csv'):
    p = float(r['FED_PENALTY_ASSESSED_AMT'] or 0); d = r['SETTLEMENT_ENTERED_DATE']
    if r['CASE_NUMBER'] in want and d[-4:] >= '2022' and p > 0: orders[r['CASE_NUMBER']][(d, p)] = (f'{d[-4:]}-{d[:2]}', p, LAW[r['PRIMARY_LAW']])
def street(a):
    a = re.sub(r'\d+(St|Nd|Rd|Th)\b', lambda m: m.group(0).lower(), re.sub(r'\s*\(.*', '', ' '.join(a.split())).title())
    return re.sub(r'\b(Nw|Ne|Sw|Se|Us|Fm|Cr|Co)\b', lambda m: m.group(0).upper(), a).replace(' And ', ' and ')
out = []
for cases, name, com, kind in PICK:
    o = sorted(x for c in cases for x in orders[c].values()); f = site[cases[0]]
    out.append({'name': name, 'com': com, 'kind': kind, 'addr': street(f['LOCATION_ADDRESS']), 'city': f['CITY'].strip().title(), 'st': f['STATE_CODE'], 'zip': f['ZIP'][:5],
                'pen': round(sum(x[1] for x in o)), 'n': len(o), 'last': o[-1][0], 'law': list(dict.fromkeys(x[2] for x in o))})
json.dump(out, open(sys.argv[2] + '/epa.json', 'w'), indent=0)
print(len(out), 'firms', sum(x['n'] for x in out), 'orders')
