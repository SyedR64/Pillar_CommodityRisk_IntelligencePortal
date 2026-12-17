"""Build data/leads.json: commodity importers sorted into Hot, Warm and Cold from public records.

Run:  uv run --no-project --with openpyxl python -I build/build_leads.py RAW_DIR WORK_DIR OUT_DIR
RAW_DIR holds the downloads (HM Revenue and Customs importer files, World Bank Pink Sheet).
WORK_DIR holds uk.pkl and ca.pkl (parsed registers) and geo.json (postcode positions).

A lead here is an organisation named in a public import record. It is not a customer and no value is claimed.
"""
import json, math, pickle, re, sys, collections, datetime, os

RAW, WORK, OUT = sys.argv[1:4]
HERE = os.path.dirname(os.path.abspath(__file__))

# Forms that are priced off an exchange or a published metal price. (code prefix, readable form, exposure 0-1)
FORMS = {
    'Aluminum': [('7601', 'Unwrought aluminum', 1), ('7602', 'Aluminum scrap', 1)],
    'Copper': [('7403', 'Refined copper', 1), ('7402', 'Copper anodes', 1), ('7404', 'Copper scrap', 1), ('2603', 'Copper concentrate', 1),
               ('7408', 'Copper wire and rod', .7), ('7407', 'Copper bar and profile', .7)],
    'Nickel': [('7502', 'Unwrought nickel', 1), ('7503', 'Nickel scrap', 1), ('7504', 'Nickel powder', .7)],
    'Zinc': [('7901', 'Unwrought zinc', 1), ('7902', 'Zinc scrap', 1), ('7903', 'Zinc dust', .7)],
    'Lead': [('7801', 'Unwrought lead', 1), ('7802', 'Lead scrap', 1)],
    'Tin': [('8001', 'Unwrought tin', 1), ('8002', 'Tin scrap', 1), ('8003', 'Tin bar and solder wire', .7)],
    'Steel': [('7204', 'Steel scrap', 1), ('7207', 'Steel billet and slab', .7), ('7208', 'Hot-rolled coil', .7)],
    'Precious metals': [('710691', 'Unwrought silver', 1), ('710610', 'Silver powder', 1), ('710812', 'Unwrought gold', 1), ('710811', 'Gold powder', 1),
                        ('711011', 'Platinum', 1), ('711021', 'Palladium', 1), ('711031', 'Rhodium', 1), ('7112', 'Precious metal scrap', 1)],
    'Battery metals': [('282520', 'Lithium hydroxide', 1), ('283691', 'Lithium carbonate', 1), ('282200', 'Cobalt oxide', 1), ('283324', 'Nickel sulfate', 1), ('810520', 'Cobalt metal and powder', 1), ('810530', 'Cobalt scrap', 1)],
    'Coffee': [('090111', 'Green coffee', 1), ('090112', 'Green decaf coffee', 1)],
}
NOT_BUYER = re.compile(r'LOGISTIC|FREIGHT|FORWARD|CARGO|SHIPPING|COURIER|EXPRESS|\bDHL|FEDEX|\bUPS\b|CUSTOMS|CLEARANCE|TRANSPORT|KUEHNE|\bDSV|PARCEL|MAIL|CEVA |'
                       r'UNIVERSITY|COLLEGE|SCHOOL|COUNCIL|\bNHS|MINISTRY|LABORATOR|INSTITUTE|MUSEUM|'
                       r'YOUXIAN|GONGSI|SHENZHEN|GUANGZHOU|YIWU|HANGZHOU|NINGBO|DONGGUAN|XIAMEN|FUZHOU|WUHAN|E-?COMMERCE|AMAZON|'
                       r'TESCO|SAINSBURY|ASDA|MORRISON|WAITROSE|JOHN LEWIS|MARKS AND SPENCER|\bALDI|\bLIDL|IKEA|ARGOS|NEXT RETAIL|PRIMARK|TK ?MAXX|B ?& ?Q|SCREWFIX|WAYFAIR', re.I)
ORG = re.compile(r'\b(LTD|LIMITED|PLC|LLP|LLC|INC|CORP|CORPORATION|COMPANY|CO|GMBH|AG|SA|SAS|SRL|SPA|BV|NV|AB|AS|OY|PTE|PTY|SL|SARL|SP ?Z ?O ?O|KG|UK|GROUP|HOLDINGS|INTERNATIONAL|METALS?|STEELS?|ALLOYS?|RECYCLING|COFFEE|ROASTERS?|TRADING|INDUSTRIES|ENGINEERING|CASTINGS|REFIN\w+|SMELT\w+|ULC|LTEE|LTÉE|INCORPORATED)\b', re.I)

def tidy(n):
    n = re.sub(r'\s+', ' ', n).strip(' .,')
    n = re.sub(r'\bL ?I ?M ?I ?T ?E ?D?$|\bLIMITE ?D?$|\bLIMIT$|\bLIMI$', 'Ltd', n, flags=re.I)
    n = re.sub(r'\bLT ?D?$', 'Ltd', n, flags=re.I); n = re.sub(r'(\(U\.?K\.?\)) L$', r'\1 Ltd', n, flags=re.I)
    n = re.sub(r'\((UK|GB|U\.K\.)$', r'(\1)', n); n = re.sub(r'\s+\)', ')', n); n = n.split('/')[0].strip() if len(n.split('/')[0]) > 5 else n
    keep = {'UK', 'GB', 'PLC', 'LLP', 'LLC', 'AG', 'SA', 'SAS', 'BV', 'NV', 'AB', 'PTE', 'USA', 'II', 'III', 'EMR', 'ULC', 'JFE', 'KG', 'SRL', 'EU', 'TT', 'FZE', 'DMCC'}
    small = {'and', 'of', 'the', 'for', 'de', 'du'}
    out = []
    for i, w in enumerate(n.split(' ')):
        b = re.sub(r'[^A-Za-z]', '', w).upper()
        if b in keep: out.append(w.upper())
        elif w.lower() in small and i: out.append(w.lower())
        elif len(b) >= 2 and not re.search('[AEIOUY]', b) and b not in ('LTD', 'ST', 'MR', 'DR') : out.append(w.upper())
        else: out.append(re.sub(r"[A-Za-zÀ-ÿ]+('S)?", lambda m: m.group(0)[0].upper() + m.group(0)[1:].lower(), w))
    return re.sub(r'\bPTE\.? Ltd', 'Pte Ltd', re.sub(r'\bLTD\b', 'Ltd', ' '.join(out)))

ABROAD = [(r'GMBH|\bKG$|EDELSTAHL', 'Germany'), (r'\bPTE\b', 'Singapore'), (r'\bBV$|\bB\.V', 'Netherlands'), (r'\bNV$', 'Belgium or Netherlands'), (r'\bAB$', 'Sweden'), (r'\bSRL$|\bSPA$|S\.P\.A', 'Italy'),
          (r'\bKFT$', 'Hungary'), (r'\bOY$', 'Finland'), (r'\bSL$', 'Spain'), (r'SP ?Z', 'Poland'), (r'\bSAS$', 'France'), (r'\bAG$', 'Switzerland or Germany'), (r'\bLLC$|\bINC$', 'United States'), (r'\bSA$', 'Continental Europe')]
def base_of(name):
    return next((c for r, c in ABROAD if re.search(r, name.upper())), '')
def town(t):
    return re.sub(r', County of$|, City of$', '', t).replace('Bournemouth, Christchurch and Poole', 'Bournemouth')

FIX = {'Performancemetalsuk': 'Performance Metals UK', 'Hardfacingcompany': 'Hardfacing Company', 'Equipmenthaulers': 'Equipment Haulers', 'Systemseuro Pe': 'Systems Europe', ' the Secretary- Co Nfidential': '', ' the Secretary- Confidential': ''}
def fixed(n):
    for a, b in FIX.items(): n = n.replace(a, b)
    return n

def forms_of(fam, codes):
    return [(lab, x) for p, lab, x in FORMS[fam] if any(c.startswith(p) for c in codes)]

# ── prices: World Bank Pink Sheet, monthly averages ───────────────────────────────────────────────────────────────────
def prices():
    import openpyxl
    ws = openpyxl.load_workbook(RAW + '/pink.xlsx', read_only=True, data_only=True)['Monthly Prices']
    rows = list(ws.iter_rows(values_only=True))
    hi = next(i for i, r in enumerate(rows) if r and any(isinstance(c, str) and c.strip().lower().startswith('aluminum') for c in r))
    head = [str(c or '').strip() for c in rows[hi]]; unit = [str(c or '').strip('() ') for c in rows[hi + 1]]
    want = {'Aluminum': 'aluminum', 'Copper': 'copper', 'Nickel': 'nickel', 'Zinc': 'zinc', 'Lead': 'lead', 'Tin': 'tin', 'Gold': 'gold', 'Silver': 'silver', 'Platinum': 'platinum',
            'Coffee, arabica': 'coffee, arabica', 'Coffee, robusta': 'coffee, robusta', 'Iron ore': 'iron ore'}
    out = {}
    for k, w in want.items():
        j = next(i for i, h in enumerate(head) if h.lower().startswith(w))
        s = [(str(r[0]).replace('M', '-'), float(r[j])) for r in rows[hi + 2:] if r and re.match(r'^\d{4}M\d\d$', str(r[0] or '')) and isinstance(r[j], (int, float))]
        s = s[-37:]
        v = [p for _, p in s]; lr = [math.log(v[i] / v[i - 1]) for i in range(len(v) - 12, len(v))]
        mu = sum(lr) / 12; vol = math.sqrt(sum((x - mu) ** 2 for x in lr) / 11) * math.sqrt(12)
        out[k] = {'unit': re.sub(r'^\$/?', '', unit[j]) , 'last': v[-1], 'month': s[-1][0], 'chg3': v[-1] / v[-4] - 1, 'chg12': v[-1] / v[-13] - 1, 'vol12': vol,
                  'hi12': max(v[-12:]), 'lo12': min(v[-12:]), 'series': [[m, round(p, 2)] for m, p in s]}
    return out
# which price series stands for each commodity family (None: no public monthly series in this build)
PRICE_OF = {'Mixed metals': None, 'Aluminum': 'Aluminum', 'Copper': 'Copper', 'Nickel': 'Nickel', 'Zinc': 'Zinc', 'Lead': 'Lead', 'Tin': 'Tin', 'Steel': None, 'Precious metals': 'Gold', 'Battery metals': None, 'Coffee': 'Coffee, arabica'}

def price_key(fam, forms):
    if fam == 'Precious metals':
        t = ' '.join(forms)
        for k in ('gold', 'silver', 'Platinum'):
            if k in t: return k.title()
        return None if ('Palladium' in t or 'Rhodium' in t) else 'Gold'
    return PRICE_OF[fam]

# ── United Kingdom: monthly register ──────────────────────────────────────────────────────────────────────────────────
def uk():
    months, T = pickle.load(open(WORK + '/uk.pkl', 'rb')); n = len(months); recent = set(months[-3:])
    out = []
    for key, t in T.items():
        if NOT_BUYER.search(t['name']) or not ORG.search(t['name']): continue
        per = [t['n'].get(m, 0) for m in months if t['n'].get(m)]
        breadth = sorted(per)[len(per) // 2] if per else 0
        best = None; fams = []
        for fam in FORMS:
            mm = t['m'].get(fam)
            if not mm: continue
            mon = {m: forms_of(fam, c) for m, c in mm.items()}; mon = {m: f for m, f in mon.items() if f}
            if not mon: continue
            # any earlier month with any product of the family means the firm is not new to it
            first_any = min(mm)
            cnt = collections.Counter(l for f in mon.values() for l, _ in f)
            exp = max(x for f in mon.values() for _, x in f)
            fams.append({'fam': fam, 'mon': sorted(mon), 'forms': [l for l, _ in cnt.most_common(3)], 'exp': exp, 'first_any': first_any})
        if not fams: continue
        fams.sort(key=lambda f: (-(f['mon'][-1] in recent), -len(f['mon']), -f['exp']))
        f = fams[0]; act = f['mon'][-1] in recent
        new = act and f['first_any'] in recent
        # keep: active firms, and lapsed firms that had bought in three months or more
        if not act and len(f['mon']) < 3: continue
        # a firm that declares a very wide range of goods is a retailer or a general importer, unless it buys this one steadily
        if breadth > 60 and len(f['mon']) < 8: continue
        if breadth > 220: continue
        mask = ''.join('1' if m in f['mon'] else '0' for m in months)
        addr = [a for a in t['addr'] if a]
        out.append({'k': 'uk-' + key[:40], 'name': tidy(t['name']), 'addr': addr, 'pc': t['pc'], 'country': 'United Kingdom', 'com': f['fam'], 'also': [x['fam'] for x in fams[1:4]],
                    'forms': f['forms'], 'exp': f['exp'], 'mask': mask, 'n': len(f['mon']), 'first': f['mon'][0], 'last': f['mon'][-1], 'active': act, 'new': new, 'breadth': breadth, 'src': 'uk'})
    return months, out

# ── Canada: yearly list of major importers ────────────────────────────────────────────────────────────────────────────
# The Canadian list also names firms based in the US that import into Canada.
CA_PROV = {'Ontario', 'Quebec', 'British Columbia', 'Alberta', 'Manitoba', 'Saskatchewan', 'Nova Scotia', 'New Brunswick', 'Newfoundland and Labrador', 'Prince Edward Island', 'Yukon', 'Northwest Territories', 'Nunavut'}

def ca():
    C = pickle.load(open(WORK + '/ca.pkl', 'rb')); out = []
    for key, t in C.items():
        if NOT_BUYER.search(t['name']): continue
        best = []
        for fam in FORMS:
            yy = {y: forms_of(fam, c) for y, c in t['y'].items()}; yy = {y: f for y, f in yy.items() if f}
            if yy: best.append((max(yy), len(yy), fam, yy))
        if not best: continue
        best.sort(key=lambda b: (-b[0], -b[1])); last, ny, fam, yy = best[0]
        cnt = collections.Counter(l for f in yy.values() for l, _ in f); exp = max(x for f in yy.values() for _, x in f)
        out.append({'k': 'ca-' + key[:40], 'name': tidy(t['name']), 'addr': [t['city']], 'prov': t['prov'], 'pc': t['pc'], 'country': 'Canada' if t['prov'] in CA_PROV else 'United States', 'com': fam, 'also': [b[2] for b in best[1:4]],
                    'forms': [l for l, _ in cnt.most_common(3)], 'exp': exp, 'years': sorted(yy), 'n': ny, 'first': str(min(yy)), 'last': str(last), 'active': False, 'new': False, 'src': 'ca'})
    return out

# ── judgement by company name: what kind of firm, and whether it probably hedges in-house already ──────────────────────
KINDS = [('Recycler', r'RECYCL|SCRAP|RECLAIM|RECOVER|SALVAGE|RECYCLAGE'), ('Coffee roaster or trader', r'COFFEE|CAFE\b|ROAST|ESPRESSO|TOSTAD|CAFFE'),
         ('Refiner or bullion dealer', r'REFIN|SMELT|BULLION|PRECIOUS|\bMINT\b|UMICORE|JOHNSON MATTHEY|METALOR|SAXONIA|TECHEMET|MASTERMELT|JEWEL'),
         ('Foundry or forge', r'CASTING|FOUNDR|DIE ?CAST|FORG(E|ING)|DYNACAST|RIXSON|HOWMET|DONCASTERS'), ('Galvanizer or plater', r'GALVANI|PLATING|PLATERS|ELECTROPLAT|NORGALV'),
         ('Battery maker', r'BATTER|LITHIUM|ENERSYS|LEOCH|YUASA|CLARIOS|GOTION|SAFT\b|ENERGY SOLUTION'),
         ('Wire, tube or extrusion maker', r'EXTRU|\bTUBES?\b|\bWIRES?\b|CABLE|CONDUCTOR|ROLLING|PRYSMIAN|LUVATA|WIELAND|NOVELIS|NEXANS|GRANGES|TRI ARROWS|PROFILE'),
         ('Metal merchant or stockist', r'METAL|ALLOY|STEEL|ALUMIN|COPPER|NICKEL|\bZINC|\bTIN\b|BRASS|COMMODIT|RESOURCES|STOCKHOLD|IMPALLOY|MINERAL|GLENCORE|TRAFIGURA|MERCURIA|GUNVOR|VITOL|TRAXYS|BOLIDEN|GERALD|WOGEN|TSUSHO|STEMCOR|AMALGAMET|CRONIMET|FERRO|SOLDER|LEAD LTD|ECO-?BAT')]
KINDS = [(k, re.compile(r)) for k, r in KINDS]
BIG = re.compile(r'GLENCORE|TRAFIGURA|MERCURIA|GUNVOR|\bVITOL|LOUIS DREYFUS|\bOLAM|CARGILL|VOLCAFE|ED ?& ?F MAN|E ?D ?& ?F MAN|MITSUI|MITSUBISHI|SUMITOMO|TOYOTA|SAMSUNG|RIO TINTO|ALCOA|ALCAN|HYDRO ALUM|HYDRO EXTR|NOVELIS|ARCELOR|'
                 r'TESLA|SALZGITTER|AURUBIS|ROTHFOS|HONDA|NISSAN|\bVALE\b|CLEVELAND-CLIFFS|JFE|POSCO|PRYSMIAN|NEXANS|JOHNSON MATTHEY|UMICORE|KOREA ZINC|LG ENERGY|PANASONIC|AMPEREX|RIVIAN|CROWN CORK|BALL ADV|BALL CORP|NESTLE|KEURIG|STARBUCKS|COSTA LTD|ROLLS-?ROYCE|\bGE \b|GENERAL ELECTRIC|AIRBUS|SAFRAN|BAE SYSTEMS|SIEMENS|\bABB\b|THYSSENKRUPP|TATA STEEL|GRANGES|BOLIDEN|SUCAFINA|NEUMANN|CLARIOS|SQM|ICL USA|JACOBS DOUWE|LAVAZZA|\\bBASF|VOLVO|\\bEMR\\b|EUROPEAN METAL REC|COFCO|HARTREE|BRITISH STEEL|AMALGAMATED METAL|ROYAL MINT|MAPEI|ASSA ABLOY|HOWMET')
BANK = re.compile(r'\bBANK|MORGAN STANLEY|JP ?MORGAN|ICBC|STANDARD CHARTERED|HSBC|STONEX|MAREX|GOLDMAN|CITIGROUP|\bUBS\b|MACQUARIE|BULLION MARKET AS|METAL EXCHANGE|BROKING|BRINKS|LOOMIS|MALCA')

def kind_of(name, com):
    u = name.upper()
    for k, r in KINDS:
        if r.search(u): return k
    return None

# ── United States: the April 2026 ocean-manifest pull the first version of this site was built on. ────────────────────
# The old list was sorted by keyword, so freight firms and consumer brands had crept in. These rows were kept by hand, judged by company name.
US = {'Aluminum': [1, 10, 18, 19, 25, 32, 33, 48, 50, 51, 54, 58, 62, 129, 161], 'Steel': [5, 34, 37, 132, 133, 135, 136, 139, 146, 162, 163, 164, 442, 444, 127, 128],
      'Copper': [36, 439, 446, 448, 449, 454, 455], 'Nickel': [438], 'Zinc': [38, 39, 170, 172, 173, 176, 182, 183, 187, 198, 199, 201],
      'Lead': [66, 73, 74, 77, 84, 85, 86, 208, 219, 228, 229, 230, 235, 243, 403, 404, 405, 407], 'Tin': [251, 289, 300, 297], 'Coffee': [282, 302],
      'Battery metals': [41, 43, 98, 101, 109, 112, 145, 337, 351, 360]}
US_FORM = {'Aluminum': 'Aluminum', 'Steel': 'Steel scrap and coil', 'Copper': 'Scrap metal', 'Nickel': 'Nickel alloy scrap', 'Zinc': 'Zinc', 'Lead': 'Lead and lead-acid batteries', 'Tin': 'Tin and tin-lined goods', 'Coffee': 'Coffee', 'Battery metals': 'Lithium cells and materials'}
COUNTRY = {'US': 'United States', 'CANADA': 'Canada', 'CA': 'Canada', 'KOREA': 'South Korea', 'BRAZIL': 'Brazil', 'SINGAPORE': 'Singapore', 'MEXICO': 'Mexico', 'TAIWAN': 'Taiwan', 'INDIA': 'India', 'CHINA': 'China', 'BE': 'Belgium'}
# the old file marks rows with no address as US; these are foreign by their legal form or name
HOME = {5: 'Vietnam', 34: 'United Arab Emirates', 132: 'Netherlands', 133: 'Spain', 198: 'Sweden', 235: 'United Kingdom', 454: 'Greece', 455: 'Malaysia', 129: 'Canada', 351: 'Canada'}
ADDR_BAD = {405, 107}
def us():
    R = json.load(open(HERE + '/source/us_manifest_2026-04.json')); out = []
    for com, ids in US.items():
        for i in ids:
            x = R[str(i)]; ctry = HOME.get(i) or COUNTRY.get(x['country'], x['country'])
            ok = bool(x['city']) and i not in ADDR_BAD and i not in HOME
            st = x['state'] if x['state'] not in ('US',) else ''
            out.append({'k': f'us-{i}', 'name': tidy(re.sub(r' (52|USA)$| ON BEHALF OF$', '', x['name'])), 'city': x['city'] if ok else '', 'region': st if i not in ADDR_BAD and i not in HOME else '', 'pc': '', 'country': ctry, 'com': com, 'also': [], 'forms': [US_FORM[com]],
                        'exp': .4 if com in ('Battery metals', 'Tin') else .7, 'n': x['shipments'], 'first': '', 'last': '2026-04', 'active': False, 'new': False, 'src': 'us', 'lat': round(x['lat'], 3) if ok and x['lat'] else None, 'lon': round(x['lon'], 3) if ok and x['lon'] else None})
    return out

# ── United States, coffee: the FDA's quarterly list of firms that brought food in (name and state only). ──────────────
# Kept: names that say roaster, importer or trader. Cafés and vending firms buy roasted coffee by the bag, so they are left out.
FDA_YES = re.compile(r'ROAST|IMPORT|TRADING|TRADERS?\b|EXPORT|GREEN COFFEE|BROKER|COFFEE (CO|COMPANY|CORP|CORPORATION|INC|MILL)\b')
FDA_NO = re.compile(r'VENDING|CAPSULE|MACHINE|EQUIPMENT|LOUNGE|COFFEE ?(HOUSE|SHOP|BAR)|\bTEA\b|EQUITY|SERVICE|SILO')
STATES = dict(x.split(':') for x in 'AL:Alabama,AK:Alaska,AZ:Arizona,AR:Arkansas,CA:California,CO:Colorado,CT:Connecticut,DE:Delaware,DC:Washington DC,FL:Florida,GA:Georgia,HI:Hawaii,ID:Idaho,IL:Illinois,IN:Indiana,IA:Iowa,KS:Kansas,KY:Kentucky,LA:Louisiana,ME:Maine,MD:Maryland,MA:Massachusetts,MI:Michigan,MN:Minnesota,MS:Mississippi,MO:Missouri,MT:Montana,NE:Nebraska,NV:Nevada,NH:New Hampshire,NJ:New Jersey,NM:New Mexico,NY:New York,NC:North Carolina,ND:North Dakota,OH:Ohio,OK:Oklahoma,OR:Oregon,PA:Pennsylvania,PR:Puerto Rico,RI:Rhode Island,SC:South Carolina,SD:South Dakota,TN:Tennessee,TX:Texas,UT:Utah,VT:Vermont,VA:Virginia,WA:Washington,WV:West Virginia,WI:Wisconsin,WY:Wyoming'.split(','))
def fda():
    import openpyxl
    out, seen = [], set()
    for ws in openpyxl.load_workbook(WORK + '/fsvp.xlsx', read_only=True):
        for r in ws.iter_rows(values_only=True):
            n, st = str(r[1] or '').strip(), str(r[2] or '').strip()
            u = n.upper(); key = re.sub(r'[^A-Z0-9]', '', u)
            if not re.search(r'COFFEE|ROASTER|ESPRESSO', u) or not FDA_YES.search(u) or FDA_NO.search(u) or key in seen: continue
            seen.add(key)
            out.append({'k': f'fda-{len(out)}', 'name': tidy(n), 'city': '', 'region': STATES.get(st, ''), 'pc': '', 'country': 'United States' if st in STATES else '', 'com': 'Coffee', 'also': [], 'forms': ['Coffee'],
                        'exp': .8, 'n': 1, 'first': '', 'last': '2026-09', 'active': True, 'new': False, 'src': 'fda', 'lat': None, 'lon': None})
    return out

# ── Singapore: no customs names are published, so the company register stands in (metals and coffee traders). ─────────
SG_COM = [('Coffee', r'COFFEE|ROASTER|KOPI'), ('Aluminum', r'ALUMIN'), ('Copper', r'COPPER'), ('Nickel', r'NICKEL|STAINLESS'), ('Tin', r'\bTIN\b|SOLDER'), ('Zinc', r'\bZINC'), ('Lead', r'\bLEAD METAL'),
          ('Battery metals', r'LITHIUM|COBALT|BATTER'), ('Precious metals', r'BULLION|PRECIOUS|\bGOLD\b|SILVER|PLATIN'), ('Steel', r'STEEL|IRON|\bORE\b'), ('Mixed metals', r'SCRAP|RECYCL|NON-?FERROUS|METAL')]
SG_FORM = {'46620': 'metals and ores trader', '46651': 'scrap dealer', '46223': 'coffee, cocoa and tea trader'}
def sg():
    out, seen = [], set()
    for r in json.load(open(WORK + '/sg_raw.json')):
        n = r['entity_name']; u = n.upper()
        if r['entity_status_description'] != 'Live Company' or str(r['annual_return_date']) < '2025-07': continue   # live, and still filing its accounts
        if not re.search(r'PTE|LTD|LIMITED', u) or r['uen'] in seen: continue          # firms only, never a person trading in their own name
        if re.search(r'DESIGN|MACHINERY|STUDIO|CAFE\b|LIBRARY|CAPITAL|HARDWARE', u): continue
        com = next((c for c, x in SG_COM if re.search(x, u)), None)
        if not com or (com == 'Coffee') != (r['primary_ssic_code'] == '46223'): continue
        seen.add(r['uen']); trade = SG_FORM[r['primary_ssic_code']]
        out.append({'k': 'sg-' + r['uen'], 'name': tidy(n), 'city': 'Singapore', 'region': '', 'pc': '', 'country': 'Singapore', 'com': com, 'also': [], 'forms': ['Registered ' + trade],
                    'exp': .9, 'n': 0, 'first': '', 'last': '', 'active': False, 'new': False, 'src': 'sg', 'lat': 1.29, 'lon': 103.85, 'sgkind': 'Recycler' if r['primary_ssic_code'] == '46651' else 'Coffee roaster or trader' if com == 'Coffee' else 'Metal merchant or stockist'})
    return out

# ── United States: small business loans. A loan is not an import: it shows a firm in the trade, its size, and fresh money. ─
# Kept: companies (never a person in their own name) that borrowed $150,000 or more in the last two years and whose name or
# industry code plainly says metal or coffee. Cancelled loans, start-ups, property firms and other recycling are left out.
SBA_FROM = '2024-10-01'
SBA_NAME = re.compile(r'METAL|SCRAP|STEEL|ALLOY|ALUMIN|COPPER|BRASS|BRONZE|\bIRON|FOUNDRY|DIE CAST|CASTING|REBAR|\bTUBE|\bWIRE|CABLE|RECYCL|COFFEE|ROAST|COAVA|\bCAFE\b')
SBA_NO = re.compile(r'PLASTIC|PAPER|\bTIRE|PALLET|GLASS|TEXTILE|RUBBER|MATTRESS|EQUIPMENT|\bOIL\b|REALTY|REAL ESTATE|PROPERT|\bTEAS?\b|AUTO|WELDING|JEWEL|\bART\b|ATELIER|CONSTRUCTION|RECYCLED MATERIALS|STORAGE|WAVE BARRIERS|SOLDIER SYSTEMS|COMPOSITE ACCESS|FIRE LANE')
SBA_SURE = ('3314', '3315')   # foundries and nonferrous mills: the code alone is enough
SBA_COM = [('Coffee', r'COFFEE|ROAST|\bCAFE\b|COAVA'), ('Aluminum', r'ALUMIN'), ('Copper', r'COPPER|BRASS|BRONZE|RED METALS|\bWIRE|CABLE'), ('Steel', r'STEEL|\bIRON|REBAR|\bTUBE')]
SBA_TRADE = {'423930': ('Recycler', 'Scrap metal'), '423510': ('Metal merchant or stockist', 'Metal stock'), '311920': ('Coffee roaster or trader', 'Coffee')}
def street(a):
    a = re.sub(r'\d+(St|Nd|Rd|Th)\b', lambda m: m.group(0).lower(), ' '.join(a.split()).title())
    return re.sub(r'\b(Nw|Ne|Sw|Se|Us|Kk)\b', lambda m: m.group(0).upper(), a).replace(' And ', ' and ')
LIKELY_HOME = re.compile(r'\b(apt|apartment)\b|senora ct', re.I)   # loan addresses that look like a home
def sba():
    by = {}
    for r in json.load(open(WORK + '/sba.json')):
        u, code = r['BorrName'].upper(), r['NaicsCode']
        if r['ApprovalDate'] < SBA_FROM or r['LoanStatus'] in ('CANCLD', 'CHGOFF') or r['BusinessType'] == 'INDIVIDUAL' or r['BusinessAge'].startswith('Startup'): continue
        if code == '335921' or SBA_NO.search(u) or not (SBA_NAME.search(u) or code.startswith(SBA_SURE)) or (code == '311920') != bool(re.search(SBA_COM[0][1], u)): continue
        by.setdefault(re.sub(r'[^A-Z0-9]', '', u), []).append(r)
    out = []
    for key, L in by.items():
        if sum(float(x['GrossApproval']) for x in L) < 150000: continue
        r = max(L, key=lambda x: (x['ApprovalDate'], float(x['GrossApproval']))); u, code = r['BorrName'].upper(), r['NaicsCode']
        com = next((c for c, x in SBA_COM if re.search(x, u)), 'Aluminum' if code.startswith('3313') or code == '331524' else 'Steel' if code in ('331110', '331210', '331221', '331511', '332111') else 'Mixed metals')
        kind, form = SBA_TRADE.get(code) or (('Foundry or forge' if code.startswith(('3315', '33211')) else 'Wire, tube or extrusion maker'), {'Mixed metals': 'Metal'}.get(com, com))
        if 'FOUNDRY' in u or 'CAST' in u: kind = 'Foundry or forge'
        out.append({'k': 'sba-' + key[:40], 'name': tidy(r['BorrName']), 'city': r['BorrCity'].title(), 'region': STATES.get(r['BorrState'], ''), 'pc': '', 'country': 'United States', 'com': com, 'also': [], 'forms': [form],
                    'exp': .8, 'n': 0, 'first': '', 'last': '', 'active': False, 'new': False, 'src': 'sba', 'lat': None, 'lon': None, 'sgkind': kind,
                    'addr': f"{street(r['BorrStreet'])}, {r['BorrCity'].title()}, {r['BorrState']} {r['BorrZip'][:5]}" if float(r['JobsSupported'] or 0) >= 5 and not LIKELY_HOME.search(r['BorrStreet']) else '',   # a very small firm's address may be someone's home
                    'loan': [round(sum(float(x['GrossApproval']) for x in L)), r['ApprovalDate'][:7], int(float(r['JobsSupported'] or 0))]})
    return out

# ── United States: metal firms named in final EPA penalty orders (build/load_epa.py). Also the trade, not a purchase. ─────
def epa():
    out = []
    for r in json.load(open(WORK + '/epa.json')):
        com, kind = r['com'], r['kind']
        form = 'Scrap metal' if com == 'Mixed metals' and kind == 'Recycler' else com + ' scrap' if kind == 'Recycler' else 'Metal' if com == 'Mixed metals' else com
        out.append({'k': 'epa-' + re.sub(r'[^A-Z0-9]', '', r['name'].upper())[:40], 'name': r['name'], 'city': r['city'], 'region': STATES.get(r['st'], ''), 'pc': '', 'country': 'United States', 'com': com, 'also': [], 'forms': [form],
                    'exp': .8, 'n': 0, 'first': '', 'last': '', 'active': False, 'new': False, 'src': 'epa', 'lat': None, 'lon': None, 'sgkind': kind or 'Manufacturer or other',
                    'epa': [r['pen'], r['last'], r['n'], r['law']], 'addr': f"{r['addr']}, {r['city']}, {r['st']} {r['zip']}"})
    return out

# ── rules that touch a buyer: (rule id, strength). Direct, dated rules count most. ────────────────────────────────────
def rules_for(l):
    c, com, scrap = l['country'], l['com'], all('scrap' in f.lower() for f in l['forms'])
    r = []
    if l['src'] == 'uk' and com in ('Aluminum', 'Steel') and not scrap: r.append(['uk-cbam-2027', 'direct'])
    if l['src'] == 'uk' and com == 'Coffee': r.append(['eu-eudr-2026', 'if it sells into the EU'])
    if l['src'] == 'uk' and com in ('Aluminum', 'Copper', 'Steel') and scrap: r.append(['eu-wsr-scrap-2027', 'if it buys scrap from the EU'])
    if l['src'] in ('us', 'fda'):
        if com in ('Aluminum', 'Steel') : r.append(['us-232-alu-steel', 'direct'])
        if com == 'Copper': r.append(['us-232-copper', 'direct'])
        if com == 'Coffee': r.append(['us-301-forced-labor-coffee', 'check the product code'])
        if com == 'Battery metals': r.append(['us-232-critical-minerals', 'watch'])
    if l['src'] in ('sba', 'epa') and com in ('Aluminum', 'Steel'): r.append(['us-232-alu-steel', 'if it buys imported metal'])
    if l['src'] in ('sba', 'epa') and com == 'Copper': r.append(['us-232-copper', 'if it buys imported metal'])
    if l['src'] == 'ca':
        if com in ('Aluminum', 'Steel') : r.append(['us-232-alu-steel', 'if it sells into the US'])
        if com == 'Copper': r.append(['us-232-copper', 'if it sells into the US'])
        if com == 'Battery metals': r.append(['us-232-critical-minerals', 'watch'])
    return r

SHOCK = .15   # a three-month price move of this size or more counts as a price shock

def stage(l, P, regs):
    """Hot: buying now, plus a dated reason to call. Warm: buying now. Cold: bought before."""
    pk = price_key(l['com'], l['forms']); p = P.get(pk) if pk else None
    why = []
    if l['active'] and not l['big']:
        if not l['kind']: return 'Warm', why, pk
        if l['new']: why.append('First import')
        if l['n'] >= 8 and any(s == 'direct' and 0 <= regs[r]['_days'] <= 120 for r, s in l['rules']): why.append('Rule date')
        if l['n'] >= 8 and p and abs(p['chg3']) >= SHOCK: why.append('Price shock')
    return ('Hot' if why else 'Warm' if l['active'] else 'Cold'), why, pk

if __name__ == '__main__':
    P = prices(); months, U = uk(); C = ca()
    regs = {r['id']: r for r in json.load(open(HERE + '/source/regulations.json'))}
    today = datetime.date.fromisoformat(os.environ.get('ASOF', datetime.date.today().isoformat()))
    for r in regs.values(): r['_days'] = (datetime.date.fromisoformat(r['key_date']) - today).days if r['key_date'] else -999
    geo = json.load(open(WORK + '/geo.json')) if os.path.exists(WORK + '/geo.json') else {}
    spots = json.load(open(WORK + '/us_spots.json')) if os.path.exists(WORK + '/us_spots.json') else {}   # build/geocode_us.py
    out = []; drop = collections.Counter()
    for l in U + C + us() + fda() + sg() + sba() + epa():
        u = l['name'].upper()
        if BANK.search(u): drop['bank or broker'] += 1; continue
        l['kind'] = l.get('sgkind') or kind_of(u, l['com']); l['big'] = bool(BIG.search(u))
        if not l['kind']:
            if l['src'] == 'uk' and l['n'] < 6: drop['uk: rare buyer, trade unclear'] += 1; continue
            if l['src'] == 'ca' and not (len(l['years']) == 3 and l['exp'] == 1): drop['ca: one-off, trade unclear'] += 1; continue
        l['rules'] = rules_for(l)
        l['stage'], l['why'], l['price'] = stage(l, P, regs)
        g = geo.get(l['pc'].replace(' ', '')) if l['pc'] else None
        if g: l['lat'], l['lon'] = g[0], g[1]; l['city'] = l.get('city') or town(g[2]); l['region'] = l.get('region') or (g[3] if len(g) > 3 else '')
        if l['src'] in ('sba', 'epa'): l['lat'], l['lon'] = spots.get(l['k'], [None, None])
        if l['src'] == 'ca': l['city'], l['region'] = l['addr'][0].title(), l['prov']
        if l['src'] == 'uk' and not l.get('city'): l['city'] = ''
        out.append(l)
    order = {'Hot': 0, 'Warm': 1, 'Cold': 2}
    out.sort(key=lambda l: (order[l['stage']], -l['n'] if l['src'] == 'uk' else 0, l['name']))
    # one company, one lead: two registers (or two filings) can spell the same firm differently. The warmer entry is kept.
    seen = {}; kept = []
    for l in out:
        key = (re.sub(r'[^A-Z0-9]+', '', re.sub(r'\b(LTD|LIMITED|PLC|LLP|LLC|INC|INCORPORATED|CORP|CORPORATION|CO|COMPANY|PTE|GMBH|BV|SA|THE)\b', ' ', l['name'].upper().replace('&', ' AND '))), l['country'])
        if key in seen: drop['listed twice'] += 1; [seen[key].setdefault(f, l[f]) for f in ('loan', 'epa', 'addr') if l.get(f) and f not in seen[key]]; seen[key]['also'] = [*dict.fromkeys(seen[key]['also'] + [c for c in [l['com'], *l['also']] if c != seen[key]['com']])]; print('merged', l['name'], l['src'], '→', seen[key]['name'], seen[key]['src']); continue
        seen[key] = l; kept.append(l)
    out = kept
    cols = ['id', 'name', 'city', 'region', 'country', 'com', 'also', 'forms', 'kind', 'big', 'stage', 'why', 'first', 'last', 'n', 'mask', 'years', 'exp', 'price', 'rules', 'src', 'lat', 'lon', 'breadth', 'base', 'loan', 'epa', 'addr']
    rows = [[l['k'], fixed(l['name']), l.get('city', ''), l.get('region', ''), l['country'], l['com'], l['also'], l['forms'], l['kind'] or 'Manufacturer or other', l['big'], l['stage'], l['why'], l['first'], l['last'], l['n'],
             l.get('mask', ''), l.get('years', []), l['exp'], l['price'], l['rules'], l['src'], l.get('lat'), l.get('lon'), l.get('breadth'), base_of(l['name']) if l['src'] == 'uk' else '', l.get('loan'), l.get('epa'), l.get('addr', '') if isinstance(l.get('addr'), str) else ''] for l in out]
    json.dump({'built': today.isoformat(), 'months': months, 'cols': cols, 'rows': rows}, open(OUT + '/leads.json', 'w'), separators=(',', ':'), ensure_ascii=False)
    json.dump({'built': today.isoformat(), 'source': 'World Bank Commodity Price Data (Pink Sheet), monthly averages', 'prices': P}, open(OUT + '/prices.json', 'w'), separators=(',', ':'))
    json.dump(sorted({l['pc'] for l in U + C if l['pc']}), open(WORK + '/postcodes.json', 'w'))
    print(len(rows), 'leads', os.path.getsize(OUT + '/leads.json') // 1024, 'KB; dropped', dict(drop))
    t = collections.Counter((l['src'], l['com'], l['stage']) for l in out)
    for src in ('uk', 'ca', 'us', 'fda', 'sg', 'sba', 'epa'):
        for fam in [*FORMS, 'Mixed metals']: print(src, fam.ljust(16), {s: t[(src, fam, s)] for s in order if t[(src, fam, s)]})
    print('hot reasons', collections.Counter(w for l in out for w in l['why']))
    print('mapped', sum(1 for l in out if l.get('lat')))
