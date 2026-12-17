"""What the chat knows: the same files the site reads (data/*.json), ranked by the same score as assets/store.js.

The weights are read out of assets/store.js, so a change there reaches the chat too. factors() and reason() mirror factorsOf()
and Store.reason() in that file; tests/parity.html checks that both give the same score and sentence for every lead."""
import json
import math
import re
from datetime import date, datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
STAGES = ['Hot', 'Warm', 'Cold']
FACTORS = ['recency', 'steady', 'exposure', 'price', 'rule', 'fit']
MONTHS = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December']
SOURCE = {'uk': 'UK importer register (HMRC), to October 2026', 'ca': 'Canadian Importers Database, 2024 list',
          'fda': 'US FDA food importer list, July to September 2026', 'sg': 'Singapore company register (ACRA), December 2026',
          'us': 'US ocean bills of lading, April 2026 pull', 'sba': 'US Small Business Administration loan file, to September 2026',
          'epa': 'EPA final penalty orders, 2022 to December 2026'}
NO_IMPORT = ('sg', 'sba', 'epa')   # the record shows the trade, never an import


def _load(name):
    return json.loads((ROOT / 'data' / f'{name}.json').read_text(encoding='utf-8'))


_L, _P, _R, _E, _S = (_load(n) for n in ('leads', 'prices', 'rules', 'events', 'sources'))
LEADS = [dict(zip(_L['cols'], row)) for row in _L['rows']]
BY_ID = {x['id']: x for x in LEADS}
PRICES, RULES, EVENTS = _P['prices'], _R['items'], _E['items']
RULE = {r['id']: r for r in RULES}
_G = _load('signals')
SIGNALS = _G['items']   # dated public events that name a firm, newest first
SIGNAL_KIND = {'contract': 'Contract win', 'filing': 'Company filing', 'trade': 'Trade record', 'news': 'Announcement', 'permit': 'Permit',
               'recall': 'Recall', 'inspection': 'Inspection', 'licence': 'Licence', 'job': 'Hiring', 'shipment': 'Shipment'}
COMMODITIES = sorted({x['com'] for x in LEADS} | {c for x in LEADS for c in x['also']})
COUNTRIES = sorted({x['country'] for x in LEADS})
KINDS = sorted({x['kind'] for x in LEADS})
WHYS = sorted({w for x in LEADS for w in x['why']})


def _weights():
    src = (ROOT / 'assets' / 'store.js').read_text(encoding='utf-8')
    body = re.search(r'DEFAULT_WEIGHTS\s*=\s*\{([^}]*)\}', src).group(1)
    w = {k: float(v) for k, v in re.findall(r'(\w+)\s*:\s*([\d.]+)', body)}
    if set(w) != set(FACTORS):
        raise ValueError('DEFAULT_WEIGHTS in assets/store.js does not name the six factors')
    return w


WEIGHTS = _weights()


# ── words ────────────────────────────────────────────────────────────────────
def month_name(s):
    m = re.fullmatch(r'(\d{4})-?(\d{2})', str(s or ''))
    return f'{MONTHS[int(m[2]) - 1]} {m[1]}' if m else str(s or '')


def day_name(iso):
    m = re.fullmatch(r'(\d{4})-(\d{2})-(\d{2})', str(iso or ''))
    return f'{MONTHS[int(m[2]) - 1]} {int(m[3])}, {m[1]}' if m else 'no date yet'


def today():
    return datetime.now(timezone.utc).date()


def days_to(iso, now=None):
    return (date.fromisoformat(iso) - (now or today())).days


def price_label(k):
    return {'Coffee, arabica': 'Arabica', 'Coffee, robusta': 'Robusta', 'Steel, US': 'US steel', 'Steel, UK': 'UK imported steel'}.get(k, k or '')


def js_round(x):
    return math.floor(x + .5)   # Math.round: halves go up


def to_fixed0(x):
    return str(js_round(x))


def bought_as(x):
    return (x['forms'][0] if len(x['forms']) == 1 else x['com']).lower()


# ── the score ────────────────────────────────────────────────────────────────
def _clamp(x):
    return max(0.0, min(1.0, x))


def factors(x, now=None):
    src, p = x['src'], PRICES.get(x['price'])
    recency = (_clamp(1 - (len(x['mask']) - 1 - x['mask'].rfind('1')) * .1) if src == 'uk' else .8 if src == 'fda' else .35 if src == 'us'
               else 0 if src in NO_IMPORT else .15 if x['last'] == '2024' else .08)
    steady = (x['n'] / len(x['mask']) if src == 'uk' else x['n'] / 3 * .8 if src == 'ca' else .4 if src == 'fda' else 0 if src in NO_IMPORT
              else _clamp(math.log10(x['n'] or 1) / 3))
    move = _clamp(abs(p['chg3']) / .25 * .5 + p['vol12'] / .5 * .5) if p else .3

    def lands(rid, how):
        r = RULE.get(rid)
        if not r:
            return 0
        if how == 'direct':
            return 1 if r['date'] and 0 <= days_to(r['date'], now) <= 120 else .5
        return .15 if how == 'watch' else .25
    rule = max([0, *(lands(a, b) for a, b in x['rules'])])
    return {'recency': recency, 'steady': steady, 'exposure': x['exp'], 'price': move, 'rule': rule,
            'fit': 0 if x['big'] else .4 if x['kind'] == 'Manufacturer or other' else 1}


def clean_weights(w):
    """The visitor's own weights from the Signal lab, or the site's. Anything odd means the site's."""
    if not isinstance(w, dict):
        return WEIGHTS
    ok = {k: w.get(k) for k in FACTORS}
    if not all(isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) and 0 <= v <= 1000 for v in ok.values()):
        return WEIGHTS
    return ok if sum(ok.values()) > 0 else WEIGHTS


def score(x, w=None, now=None):
    w, f = w or WEIGHTS, factors(x, now)
    return js_round(sum(w[k] * f[k] for k in FACTORS) / (sum(w.values()) or 1) * 100)


def money(n):
    return '$' + f'{n / 1e6:.1f}'.replace('.0', '') + ' million' if n >= 1e6 else f'${n:,}'


def loan_text(x):
    amount, month, jobs = x['loan']
    tail = f". {jobs} {'job' if jobs == 1 else 'jobs'}" if jobs else ''
    return f'Approved for {money(amount)} in federal small business loans, latest {month_name(month)}{tail}'


def epa_text(x):
    total, month, n, over = x['epa']
    head = 'EPA penalty order' if n == 1 else f'{n} EPA penalty orders, latest'
    return f"{head} in {month_name(month)}: ${total:,} over {' and '.join(over)} rules"


def reason(x, now=None):
    """One sentence: why call this firm now."""
    p, form, out, src = PRICES.get(x['price']), bought_as(x), [], x['src']
    if 'First import' in x['why']:
        out.append(f"Brought in {form} for the first time in {month_name(x['first'])}")
    elif src == 'uk' and x['stage'] != 'Cold':
        out.append(f"Imported {form} in {x['n']} of the last {len(x['mask'])} months, most recently {month_name(x['last'])}")
    elif src == 'uk':
        out.append(f"Imported {form} in {x['n']} months, then stopped after {month_name(x['last'])}")
    elif src == 'fda':
        out.append('Brought coffee into the US between July and September 2026')
    elif src == 'sba':
        out.append(loan_text(x))
    elif src == 'epa':
        out.append(epa_text(x))
    elif src == 'sg':
        out.append(f"{x['forms'][0]} in Singapore")
    elif src == 'ca':
        out.append(f"On Canada's major-importer list for {form} in {', '.join(map(str, x['years']))}")
    else:
        out.append(f"{int(x['n']):,} ocean shipments in the April 2026 manifest pull")
    r = next((RULE[a] for a, b in x['rules'] if b == 'direct' and a in RULE), None)
    if 'Rule date' in x['why'] and r:
        out.append(f"{r['short']} {'starts' if days_to(r['date'], now) > 0 else 'started'} {day_name(r['date'])}")
    elif p and abs(p['chg3']) >= .05:
        out.append(f"{price_label(x['price'])} {'fell' if p['chg3'] < 0 else 'rose'} {to_fixed0(abs(p['chg3'] * 100))}% in three months")
    return '. '.join(out) + '.'


# ── lookups ──────────────────────────────────────────────────────────────────
def _bare(s):
    s = re.sub(r'\b(pte|ltd|limited|plc|llc|inc|co|company|corp)\b\.?', '', str(s).lower())
    return re.sub(r'[^a-z0-9]+', ' ', s).strip()


def find(stage='', commodity='', country='', reason_to_call='', rule='', kind='', text='', weights=None, source=''):
    t = text.strip().lower()

    def keep(x):
        return ((not stage or x['stage'] == stage) and (not commodity or x['com'] == commodity or commodity in x['also'])
                and (not country or x['country'] == country) and (not reason_to_call or reason_to_call in x['why'])
                and (not rule or any(a == rule and b == 'direct' for a, b in x['rules'])) and (not kind or x['kind'] == kind) and (not source or x['src'] == source)
                and (not t or t in f"{x['name']} {x['city']} {x['region']} {x['com']} {' '.join(x['forms'])}".lower()))
    rows = [(x, score(x, weights)) for x in LEADS if keep(x)]
    rows.sort(key=lambda r: (STAGES.index(r[0]['stage']), -(r[0]['com'] == commodity) if commodity else 0, -r[1], r[0]['name'].lower()))
    return rows


def by_name(name):
    """The firm meant by a name: an exact match, then the closest names that contain it."""
    b = _bare(name)
    if not b:
        return None, []
    exact = [x for x in LEADS if _bare(x['name']) == b]
    if exact:
        return min(exact, key=lambda x: STAGES.index(x['stage'])), []
    near = [x for x in LEADS if f' {b} ' in f" {_bare(x['name'])} " or (len(b) > 4 and b in _bare(x['name']))]
    return (near[0], []) if len(near) == 1 else (None, near[:8])


def counts(rows):
    return {s: sum(1 for x in rows if x['stage'] == s) for s in STAGES}


def lead_line(x, sc):
    place = ', '.join(v for v in (x['city'], x['country']) if v and v != x['country']) or x['country']
    if x['country'] not in place:
        place += f", {x['country']}"
    return f"- {x['name']} | {x['stage']} | score {sc} | {x['com']} | {x['kind']} | {place} | {reason(x)}"


def events_for(x, n=3):
    home = {'uk': 'Europe', 'ca': 'Americas', 'us': 'Americas', 'fda': 'Americas', 'sba': 'Americas', 'epa': 'Americas', 'sg': 'Asia Pacific'}[x['src']]
    scrap = x['com'] == 'Mixed metals' or any('scrap' in f.lower() for f in x['forms'])
    ev = [e for e in EVENTS if e['start'] and days_to(e['start']) >= 0 and (x['com'] in e['commodities'] or (scrap and 'Scrap' in e['commodities']))]
    return sorted(ev, key=lambda e: (e['region'] != home, e['start']))[:n]


EXAMPLE = {'Coffee, arabica': (19, 'a 19-ton container'), 'Coffee, robusta': (19, 'a 19-ton container'), 'Gold': (100, '100 ounces'), 'Platinum': (100, '100 ounces'), 'Silver': (5000, '5,000 ounces')}


def swing(x):
    """Three months of price move on an example order, as Store.swing() has it. -> (dollars, order, fell) or None."""
    p = PRICES.get(x['price'])
    if not p or p['unit'] == 'index' or abs(p['chg3']) < .02:
        return None
    n, on = EXAMPLE.get(x['price'], (25, '25 tons'))
    raw = abs(p['series'][-1][1] - p['series'][-4][1]) * (1000 if p['unit'] == 'kg' else 1) * n
    step = 10 ** (math.floor(math.log10(raw)) - 1)
    return round(math.floor(raw / step + .5) * step), on, p['chg3'] < 0


def lead_text(x, weights=None):
    L = [f"{x['name']} ({x['stage']}, score {score(x, weights)} of 100)", f"Where: {', '.join(v for v in (x['city'], x['region'], x['country']) if v)}",
         f"Type of firm: {x['kind']}" + ('. Large group, likely to have its own trading desk' if x['big'] else ''),
         f"Buys: {', '.join(x['forms'])}" + (f". Also: {', '.join(x['also'])}" if x['also'] else ''), f'Why now: {reason(x)}', f"Source: {SOURCE[x['src']]}"]
    if x.get('addr'):
        L.append(f"Address: {x['addr']}")
    if x['src'] in ('sba', 'epa'):
        L.append('Note: known to be in the trade. Nothing here shows an import or a purchase.')
    if x['src'] == 'sg':
        L.append('Note: registered in the trade. Its imports are not public, so nothing shows that it is buying now.')
    for a, how in x['rules']:
        r = RULE.get(a)
        if r:
            lead = {'direct': 'Rule that lands on this firm', 'watch': 'Rule to watch'}.get(how, 'Rule that may touch this firm')
            L.append(f"{lead}: {r['name']} ({r['status']}, {day_name(r['date'])}). {r['what']} Line to open with: {r['opener']}")
    p = PRICES.get(x['price'])
    if p:
        L.append(f"Price: {price_line(x['price'], p)}")
        w = swing(x)
        if w:
            L.append(f"Put this in a message: {price_label(x['price'])} has {'fallen' if w[2] else 'risen'} about ${w[0]:,} on {w[1]} at the benchmark price in three months. The amount is an example. How much this firm buys is not public.")
    ev = events_for(x)
    if ev:
        L.append('Events to meet them: ' + '; '.join(event_line(e) for e in ev))
    return '\n'.join(L)


def price_line(k, p):
    if p['unit'] == 'index':
        return f"{price_label(k)} {p['chg3'] * 100:+.0f}% over three months to {month_name(p['month'])}, {p['chg12'] * 100:+.0f}% over a year ({p['by']}; an index, so there is no price per ton and no dollar figure)"
    unit = {'mt': 'ton', 'troy oz': 'ounce', 'kg': 'kilogram', 'dmtu': 'dry ton'}.get(p['unit'], p['unit'])
    last = f"{p['last']:,.2f}" if p['last'] < 100 else f"{p['last']:,.0f}"
    return f"{price_label(k)} ${last} per {unit} in {month_name(p['month'])}, {p['chg3'] * 100:+.0f}% over three months, {p['chg12'] * 100:+.0f}% over a year"


def event_line(e):
    when = f"{day_name(e['start'])} to {day_name(e['end'])}" if e['start'] else 'dates not announced'
    return f"{e['name']}, " + (f"{e['city']}, " if e['city'] not in e['name'] else '') + f"{e['country']}, {when}"


def signal_line(s):
    place = ', '.join(v for v in (s['city'], s['country']) if v)
    note = ' Background only: never mention it in a message.' if s['kind'] in ('recall', 'inspection') else ''
    if s['kind'] == 'filing': note += ' Only a phrase match, often standard risk wording: say the report mentions it, not that the firm said it was affected.'
    return f"- {s['name']} | {day_name(s['date'])} | {SIGNAL_KIND[s['kind']]} | {s['com']} | {place} | {s['what']} Source: {s['source']}.{note}"


def signals_for(days=0, commodity='', country='', kind='', text='', now=None):
    t = text.strip().lower()
    return [s for s in SIGNALS if (not days or -days_to(s['date'], now) <= days) and (not commodity or s['com'] == commodity) and (not country or s['country'] == country)
            and (not kind or s['kind'] == kind) and (not t or t in f"{s['name']} {s['what']} {s['city']}".lower())]


def digest():
    """Everything small enough to keep in front of Claude: counts, prices, rules, events, sources and countries. The same text
    for everyone, so it is cached. No dates relative to today in here."""
    c, n = counts(LEADS), len(LEADS)
    out = [f"LEADS: {n:,} firms. {c['Hot']} hot, {c['Warm']} warm, {c['Cold']} cold. List built {day_name(_L['built'])}.", f'{len(COUNTRIES)} countries (hot, warm, cold):']
    for k in COUNTRIES:
        q = counts([x for x in LEADS if x['country'] == k])
        out.append(f"- {k}: {q['Hot']}, {q['Warm']}, {q['Cold']}")
    out.append('By commodity (hot, warm, cold). A firm that buys two is counted under both:')
    for k in sorted({x['com'] for x in LEADS}):
        q = counts([x for x, _ in find(commodity=k)])   # the same rule as the site's filter
        out.append(f"- {k}: {q['Hot']}, {q['Warm']}, {q['Cold']}")
    out.append('By source (hot, warm, cold):')
    for k, name in SOURCE.items():
        q = counts([x for x in LEADS if x['src'] == k])
        out.append(f"- [{k}] {name}: {q['Hot']}, {q['Warm']}, {q['Cold']}")
    out.append('Why the hot ones are hot: ' + ', '.join(f"{w} {sum(1 for x in LEADS if x['stage'] == 'Hot' and w in x['why'])}" for w in WHYS))
    out.append(f"\nNEW SIGNALS: {len(SIGNALS)} dated public events naming {len({s['co'] for s in SIGNALS})} firms, checked {day_name(_G['checked'])}. They show a likely need for the material, not a purchase. "
               'Most of these firms are not on the import list. Use recent_signals to read them.')
    by = {}
    for s in SIGNALS:
        by[s['source']] = by.get(s['source'], 0) + 1
    out += [f'- {k}: {v}' for k, v in sorted(by.items(), key=lambda kv: -kv[1])]
    out.append('\nPRICES (World Bank monthly averages, unless another source is named):')
    out += [f'- {price_line(k, p)}' for k, p in PRICES.items()]
    out.append('\nRULES:')
    for r in RULES:
        hit = sum(1 for x in LEADS if any(a == r['id'] and b == 'direct' for a, b in x['rules']))
        out.append(f"- [{r['id']}] {r['name']} ({r['where']}). {r['status']}: {r['date_label']}, {day_name(r['date'])}. {r['what']} Who: {r['who']} Confidence: {r['confidence']}."
                   + (f" Note: {r['note']}" if r.get('note') else '') + f' Lands directly on {hit} leads.')
    out.append('\nEVENTS:')
    for e in sorted(EVENTS, key=lambda e: e['start'] or '9'):
        out.append(f"- {event_line(e)}. {', '.join(e['commodities'])}. {e['who'] or ''}" + (' Publishes a list of attendees or exhibitors.' if e['list'] else '') + ('' if e['confirmed'] else ' Not confirmed.'))
    out.append('\nDATA SOURCES:')
    out += [f"- {s['name']} ({s['by']}): {s['gives']}. {s['every']}, {s['cost']}. {'In use' if s['used'] else 'Not in use yet'}. {s.get('limit') or ''}" for s in _S['items']]
    out.append('\nCOUNTRIES, and how to find buyers in each:')
    out += [f"- {w['country']}: {w['route']}. {w['first']}. {w['how']}" + ('' if w['sure'] else ' Not confirmed.') for w in _S['world']]
    return '\n'.join(out)


# ── the tools ────────────────────────────────────────────────────────────
def tools():
    def pick(values, what):
        return {'type': 'string', 'enum': values, 'description': what}
    return [
        {'name': 'find_leads', 'description': 'Search the lead list. Returns how many firms match, the split by hot, warm and cold, and the best ones first with the reason to call each. '
                                              'Use it for any question about which firms, how many, or who to call. Leave a filter out when the person did not ask for it.',
         'input_schema': {'type': 'object', 'additionalProperties': False, 'properties': {
             'stage': pick(STAGES, 'Hot: buying now with a dated reason to call. Warm: buying now. Cold: bought before, or on a public record as being in the trade.'),
             'commodity': pick(COMMODITIES, 'What the firm buys'), 'country': pick(COUNTRIES, 'Where the firm is'),
             'reason': pick(WHYS, 'The dated reason that makes a firm hot'), 'rule': pick([r['id'] for r in RULES], 'Only firms this rule lands on directly'),
             'source': pick(list(SOURCE), 'The public record the firm came from: ' + '; '.join(f'{k} is {v}' for k, v in SOURCE.items())),
             'kind': pick(KINDS, 'Type of firm'), 'text': {'type': 'string', 'description': 'Words to find in the name, town or goods, such as "scrap" or "Birmingham"'},
             'limit': {'type': 'integer', 'description': 'How many firms to return, 1 to 25. Default 10.'}}}},
        {'name': 'open_lead', 'description': 'Read one firm\'s full record: what it buys, why now, the rules and price that touch it, events to meet it at. '
                                             'Use it before writing a message to a firm or answering a question about one firm.',
         'input_schema': {'type': 'object', 'additionalProperties': False, 'required': ['name'], 'properties': {'name': {'type': 'string', 'description': 'The firm\'s name'}}}},
        {'name': 'recent_signals', 'description': 'Read dated public events that name a firm and involve a metal or coffee, such as contract wins, announcements, trade notices and permits, newest first. '
                                                  'Use it for questions about what happened lately, yesterday or this week, and who to add to the pipeline now.',
         'input_schema': {'type': 'object', 'additionalProperties': False, 'properties': {
             'days': {'type': 'integer', 'description': 'Only events from the last this many days, such as 2, 7 or 30. Leave out for all of them.'},
             'commodity': pick(sorted({s['com'] for s in SIGNALS}), 'The material involved'), 'country': pick(sorted({s['country'] for s in SIGNALS if s['country']}), 'Where the firm is'),
             'kind': pick(sorted({s['kind'] for s in SIGNALS}), 'Type of event'), 'text': {'type': 'string', 'description': 'Words to find in the firm name or the event'},
             'limit': {'type': 'integer', 'description': 'How many to return, 1 to 25. Default 10.'}}}},
    ]


def status_text(name):
    return {'find_leads': 'Searching the leads', 'open_lead': 'Reading the record', 'recent_signals': 'Checking what is new'}.get(name, 'Looking it up')


def run_tool(name, args, weights=None):
    """-> (text for Claude, is it an error, firms to link in the answer)."""
    if not isinstance(args, dict):
        return 'The input must be an object.', True, []
    if name == 'open_lead':
        n = args.get('name')
        if not isinstance(n, str) or not n.strip():
            return 'Give the name of a firm.', True, []
        x, near = by_name(n[:200])
        mine = [s for s in SIGNALS if _bare(s['name']) == _bare(n[:200]) or (x and s['co'] == x['id'])]
        news = ('\nNew signals:\n' + '\n'.join(signal_line(s) for s in mine[:6])) if mine else ''
        if x:
            return lead_text(x, weights) + news, False, [x]
        if mine:
            return f"{mine[0]['name']} is not on the import list. What we know comes from these events, and nothing here shows an import or a purchase.{news}", False, [{'id': mine[0]['co'], 'name': mine[0]['name']}]
        if near:
            return 'No exact match. Did they mean one of these?\n' + '\n'.join(f"- {y['name']} ({y['country']})" for y in near), False, near
        return 'That firm is not on the list.', False, []
    if name == 'recent_signals':
        for k, vals in {'commodity': {s['com'] for s in SIGNALS}, 'country': {s['country'] for s in SIGNALS}, 'kind': {s['kind'] for s in SIGNALS}}.items():
            if args.get(k) not in (None, '') and args[k] not in vals:
                return f"{k} must be one of: {', '.join(sorted(vals))}", True, []
        whole = lambda v, d, top: max(1, min(top, v)) if isinstance(v, int) and not isinstance(v, bool) else d
        text = args.get('text') or ''
        if not isinstance(text, str):
            return 'text must be words.', True, []
        rows = signals_for(whole(args.get('days'), 0, 400), args.get('commodity') or '', args.get('country') or '', args.get('kind') or '', text[:80])
        if not rows:
            return f"No event matches. The newest on file is from {day_name(SIGNALS[0]['date'])}." if SIGNALS else 'No events on file.', False, []
        top = rows[:whole(args.get('limit'), 10, 25)]
        return f"{len(rows)} events match. The newest {len(top)}:\n" + '\n'.join(signal_line(s) for s in top), False, [{'id': s['co'], 'name': s['name']} for s in top]
    if name == 'find_leads':
        allowed = {'stage': STAGES, 'commodity': COMMODITIES, 'country': COUNTRIES, 'reason': WHYS, 'rule': list(RULE), 'kind': KINDS, 'source': list(SOURCE)}
        for k, vals in allowed.items():
            if args.get(k) not in (None, '') and args[k] not in vals:
                return f"{k} must be one of: {', '.join(vals)}", True, []
        text, limit = args.get('text') or '', args.get('limit')
        if not isinstance(text, str):
            return 'text must be words.', True, []
        limit = max(1, min(25, limit)) if isinstance(limit, int) and not isinstance(limit, bool) else 10
        rows = find(args.get('stage') or '', args.get('commodity') or '', args.get('country') or '', args.get('reason') or '', args.get('rule') or '',
                    args.get('kind') or '', text[:80], weights, args.get('source') or '')
        if not rows:
            return 'No firm matches. Try fewer filters.', False, []
        c, top = counts([x for x, _ in rows]), rows[:limit]
        head = f"{len(rows):,} firms match: {c['Hot']} hot, {c['Warm']} warm, {c['Cold']} cold. The best {len(top)}:"
        return head + '\n' + '\n'.join(lead_line(x, s) for x, s in top), False, [x for x, _ in top]
    return f'Unknown tool {name}.', True, []
