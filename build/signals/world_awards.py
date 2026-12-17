#!/usr/bin/env python3
"""Daily fetch: non-US public contract awards to firms buying copper/aluminium/steel/base metals/coffee.
Sources: EU TED API v3 (keyless), UK Find a Tender OCDS (keyless). Run: python3 -I world_awards.py"""
import json, re, datetime, urllib.request, os
OUT = __import__("sys").argv[1]
UA = {"User-Agent": "Mozilla/5.0 (compatible; public-data-fetch)", "Content-Type": "application/json"}
TODAY = datetime.date.today(); OLDEST = TODAY - datetime.timedelta(days=45)
CNAME = {"AUT":"Austria","BEL":"Belgium","BGR":"Bulgaria","HRV":"Croatia","CYP":"Cyprus","CZE":"Czechia","DNK":"Denmark","EST":"Estonia","FIN":"Finland","FRA":"France","DEU":"Germany","GRC":"Greece","HUN":"Hungary","IRL":"Ireland","ITA":"Italy","LVA":"Latvia","LTU":"Lithuania","LUX":"Luxembourg","MLT":"Malta","NLD":"Netherlands","POL":"Poland","PRT":"Portugal","ROU":"Romania","SVK":"Slovakia","SVN":"Slovenia","ESP":"Spain","SWE":"Sweden","NOR":"Norway","ISL":"Iceland","CHE":"Switzerland","GBR":"United Kingdom","GB":"United Kingdom","UK":"United Kingdom","TUR":"Turkey","SRB":"Serbia","MKD":"North Macedonia","ALB":"Albania","MNE":"Montenegro","BIH":"Bosnia and Herzegovina","UKR":"Ukraine","MDA":"Moldova","LIE":"Liechtenstein","USA":"United States","CHN":"China","CAN":"Canada","ISR":"Israel","KOR":"South Korea","JPN":"Japan","IND":"India"}
CABLE = ("4432", "313")
BASE = [("15861", "Coffee"), ("1472", "Aluminum"), ("14715", "Copper"), ("14713", "Zinc"), ("14712", "Lead"), ("14714", "Tin"), ("14730", "Nickel"), ("14622", "Steel"), ("14711", "Steel")]
STRUCT = ("44212", "44210", "44333", "34946")
W = lambda *a: re.compile("|".join(a), re.I)
CU = W(r"\bcopper", "kupfer", r"\bcuivre", r"\bcobre", r"\brame\b", r"\bkoper", r"mied[zź]", r"\bměd", r"\bmed[ií]", r"\bréz", r"\bkobber", r"\bkoppar", r"\bkupari", r"\bcupru", r"\bvask", r"\bvarš", r"\bbakar", r"\bbaker", r"\bμεταλλ?ο?χαλκ", r"\bχαλκ", r"\bNYY\b", r"\bCu\b")
AL = W(r"alumin", r"\balu\b", r"hliník", r"\bAl\b", r"αλουμίν")
ST = W(r"\bsteel", r"\bstahl", r"\bacier", r"\bacero", r"acciaio", r"\bstaal", r"\bstål", r"\bstal[ie]?\b", r"\bocel", r"\bteräs", r"\boțel", r"\bjekl", r"\bčelik", r"\bplien", r"\bterase", r"\bacél", r"\bmetal", r"\bmetaal")
STEELONLY = W(r"\bsteel", r"\bstahl", r"\bacier", r"\bacero", r"acciaio", r"\bstaal", r"\bstål", r"\bstal[ie]?\b", r"\bocel", r"\bteräs", r"\boțel", r"\bjekl", r"\bčelik", r"\bplien", r"\bterase", r"\bacél")
FIBRE = W(r"fib(re|er)", r"optic", r"optisch", r"optique", r"óptic", r"ottic", r"światłowod", r"\bLWL\b", r"glasfaser", r"\bFO\b", r"\bUTP\b", r"\bcat ?6", r"\bcat ?5", r"\bdata ?cable", r"datenkabel", r"\bRJ45", r"vlákn", r"üvegszál", r"valokaapel", r"fibr")
PERSON = re.compile(r"^[A-ZÀ-Ž][a-zà-ž]+ [A-ZÀ-Ž][a-zà-ž]+$")

def commodity(cpv, text):
    """Main CPV + notice text. Returns commodity or None (drop)."""
    if not cpv: return None
    if cpv.startswith(CABLE):
        if FIBRE.search(text): return None
        cu, al = bool(CU.search(text)), bool(AL.search(text))
        return "Copper" if cu and not al else "Aluminum" if al and not cu else "Mixed metals"
    for p, k in BASE:
        if cpv.startswith(p): return k
    if cpv.startswith(STRUCT) and not cpv.startswith("4421231"):
        return "Steel" if STEELONLY.search(text) else "Mixed metals" if ST.search(text) else None
    return None

def named(com, text):
    return {"Copper": CU, "Aluminum": AL, "Steel": STEELONLY}.get(com, None) is not None and bool({"Copper": CU, "Aluminum": AL, "Steel": STEELONLY}[com].search(text)) or com == "Coffee" and bool(W("caf", "coffee", "kaffee", "kaw", "káv", "koffie", "kahvi").search(text))

def post(url, body):
    r = urllib.request.Request(url, data=json.dumps(body).encode(), headers=UA)
    return json.load(urllib.request.urlopen(r, timeout=60))

def pick(d):
    if not d: return None
    if isinstance(d, dict):
        for l in ("eng", "ENG"):
            if l in d: return d[l][0] if isinstance(d[l], list) else d[l]
        v = next(iter(d.values())); return v[0] if isinstance(v, list) else v
    return d[0] if isinstance(d, list) else d

def flat(v):
    if not v: return ""
    if isinstance(v, dict): return " ".join(flat(x) for x in v.values())
    if isinstance(v, list): return " ".join(flat(x) for x in v)
    return str(v)

def ted():
    codes = "15861000 15861100 14720000 14721000 14722000 14715000 14713000 14712000 14714000 14730000 14622000 14711000 44210000 44212000 44333000 34946000 44321000 44322000 31320000 31321000 31330000 31300000 31310000 31340000"
    q = f"classification-cpv IN ({codes}) AND notice-type IN (can-standard can-social can-modif) AND publication-date>={OLDEST:%Y%m%d} SORT BY publication-date DESC"
    fields = ["publication-number", "publication-date", "notice-title", "winner-name", "winner-country", "winner-city",
              "classification-cpv", "total-value", "total-value-cur", "winner-decision-date", "buyer-name",
              "title-proc", "description-proc", "title-lot", "description-lot"]
    out = []
    for page in range(1, 8):
        d = post("https://api.ted.europa.eu/v3/notices/search", {"query": q, "fields": fields, "limit": 100, "page": page})
        ns = d.get("notices", [])
        for n in ns:
            cpvs = n.get("classification-cpv", [])
            text = " ".join(flat(n.get(k)) for k in ("title-proc", "description-proc", "title-lot", "description-lot"))
            com = commodity(cpvs[0] if cpvs else "", text)
            if not com: continue
            names = n.get("winner-name") or {}
            names = (names.get("eng") or next(iter(names.values()), [])) if isinstance(names, dict) else names
            if not names: continue
            ctry = n.get("winner-country") or [None]; city = n.get("winner-city") or [None]
            pub = (n.get("publication-date") or "")[:10]
            dd = (n.get("winner-decision-date") or [None])[0]; dd = dd[:10] if dd else pub
            if dd < OLDEST.isoformat() or dd > pub: dd = pub
            et = (n.get("notice-title") or {}).get("eng", "")
            label = et.split(" – ")[1].strip() if et.count(" – ") >= 2 else LABEL.get(com, com)
            buyer = (pick(n.get("buyer-name")) or "a public buyer").strip()
            val = n.get("total-value"); cur = (n.get("total-value-cur") or [None])[0]
            if isinstance(val, list): val = val[0] if val else None
            for i, nm in enumerate(dict.fromkeys(names)):
                if PERSON.match(nm.strip()): continue  # skip likely private individuals
                c3 = ctry[min(i, len(ctry)-1)]
                out.append({"company": nm.strip(), "country": CNAME.get(c3, c3), "region": "Europe",
                            "city": city[min(i, len(city)-1)], "date": dd, "published": pub, "commodity": com,
                            "what": f"Won contract to supply {label.lower()} to {buyer}", "usd": float(val) if val and cur == "USD" else None,
                            "value": f"{val} {cur}" if val and cur else None, "source": "EU TED",
                            "url": f"https://ted.europa.eu/en/notice/-/detail/{n['publication-number']}",
                            "kind": "contract", "_buyer": buyer, "_named": named(com, text), "_v": (val, cur)})
        if len(ns) < 100: break
    return out

def cf():
    """UK Contracts Finder OCDS search (keyless). Rate-limited (HTTP 429) at times; skipped if refused."""
    out = []
    url = f"https://www.contractsfinder.service.gov.uk/Published/Notices/OCDS/Search?stages=award&publishedFrom={OLDEST}&size=100"
    for _ in range(10):
        d = json.load(urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60))
        for r in d.get("releases", []):
            t = r.get("tender", {}); text = f"{t.get('title','')} {t.get('description','')}"
            cpv = (t.get("classification") or {}).get("id", "") or next((i.get("classification", {}).get("id", "") for i in t.get("items", [])), "")
            com = commodity(cpv, text)
            if not com: continue
            buyer = (r.get("buyer") or {}).get("name", "a public buyer")
            for a in r.get("awards", []):
                for sup in a.get("suppliers", []):
                    nm = sup.get("name")
                    if not nm or PERSON.match(nm.strip()): continue
                    v = a.get("value") or {}
                    out.append({"company": nm.strip(), "country": "United Kingdom", "region": "Europe", "city": None,
                                "date": (a.get("date") or r.get("date") or "")[:10], "published": (r.get("date") or "")[:10],
                                "commodity": com, "what": f"Won {t.get('title','contract')[:80]} from {buyer}",
                                "usd": None, "value": f"{v.get('amount')} {v.get('currency')}" if v.get("amount") else None,
                                "source": "UK Contracts Finder", "url": f"https://www.contractsfinder.service.gov.uk/Notice/{r.get('ocid','').split('-')[-1]}",
                                "kind": "contract", "_buyer": buyer, "_named": named(com, text), "_v": (v.get("amount"), v.get("currency"))})
        nxt = (d.get("links") or {}).get("next")
        if not nxt: break
        url = nxt
    return out

def fts():
    out = []
    url = f"https://www.find-tender.service.gov.uk/api/1.0/ocdsReleasePackages?stages=award&updatedFrom={OLDEST}T00:00:00&limit=100"
    for _ in range(15):
        d = json.load(urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=60))
        for r in d.get("releases", []):
            t = r.get("tender", {})
            com = commodity(t.get("classification", {}).get("id", ""), f"{t.get('title','')} {t.get('description','')}")
            if not com: continue
            parties = {p["id"]: p for p in r.get("parties", [])}
            buyer = (r.get("buyer") or {}).get("name", "a public buyer")
            for a in r.get("awards", []):
                if a.get("status") not in (None, "active"): continue
                for s in a.get("suppliers", []):
                    p = parties.get(s.get("id"), {}); nm = s.get("name") or p.get("name")
                    if not nm or PERSON.match(nm.strip()): continue
                    ad = p.get("address", {}); v = a.get("value") or {}
                    dd = (a.get("date") or r.get("date") or "")[:10]
                    out.append({"company": nm.strip(), "country": CNAME.get(ad.get("countryName") or ad.get("country"), ad.get("countryName") or ad.get("country")), "region": "Europe",
                                "city": ad.get("locality"), "date": dd, "published": (r.get("date") or "")[:10], "commodity": com,
                                "what": f"Won {LABEL[com]} contract from {buyer[:60]}"[:110],
                                "usd": v.get("amount") if v.get("currency") == "USD" else None,
                                "value": f"{v.get('amount')} {v.get('currency')}" if v.get("amount") else None,
                                "source": "UK Find a Tender", "url": f"https://www.find-tender.service.gov.uk/Notice/{r.get('id','').split('-')[2] if r.get('id','').count('-')>=2 else ''}".rstrip("/"),
                                "kind": "contract", "_buyer": buyer, "_named": False, "_v": (v.get("amount"), v.get("currency"))})
        nxt = (d.get("links") or {}).get("next")
        if not nxt or not d.get("releases"): break
        url = nxt
    return out

if __name__ == "__main__":
    ev = []
    for f in (ted, fts, cf):
        try:
            got = f(); print(f.__name__, len(got)); ev += got
        except Exception as e:
            print(f.__name__, "failed:", e)
    ev = [e for e in ev if e["date"] and e["date"] >= OLDEST.isoformat()]
    groups = {}
    for e in sorted(ev, key=lambda e: (e["date"], e["published"] or ""), reverse=True):
        y, w, _ = datetime.date.fromisoformat(e["date"]).isocalendar()
        k = (e["company"].lower(), e["_buyer"].lower(), y, w)
        g = groups.setdefault(k, {**e, "_n": 0, "_sum": 0.0, "_cur": e["_v"][1], "_ok": True})
        g["_n"] += 1; g["_named"] = g["_named"] or e["_named"]
        if e["_v"][0] and e["_v"][1] == g["_cur"]: g["_sum"] += float(e["_v"][0])
        elif e["_v"][0]: g["_ok"] = False
    res = []
    for g in groups.values():
        if g["_n"] > 1:
            g["what"] = g["what"].replace("Won contract", f"Won {g['_n']} call-offs", 1)
            g["value"] = f"{g['_sum']:.2f} {g['_cur']} (sum of {g['_n']} awards)" if g["_ok"] and g["_sum"] else None
            g["usd"] = g["_sum"] if g["_ok"] and g["_cur"] == "USD" and g["_sum"] else None
        g["what"] = " ".join(g["what"].split()[:19])
        res.append(g)
    res.sort(key=lambda e: (e["date"], e["published"] or ""), reverse=True)
    res = res[:100]
    named_n = sum(1 for e in res if e["_named"])
    for e in res:
        for k in [k for k in e if k.startswith("_")]: e.pop(k)
    print("rows with metal/coffee named in text:", named_n)
    json.dump(res, open(OUT, "w"), ensure_ascii=False, indent=1)
    print("wrote", len(res))
