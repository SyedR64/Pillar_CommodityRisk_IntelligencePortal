#!/usr/bin/env python3 -I
"""Pillar plant/operating-record signals. Public, keyless sources only. Rerun daily:
   python3 -I plants.py   -> writes plants.json beside this file."""
import json, os, re, urllib.request, urllib.parse, datetime as dt
HERE = os.path.dirname(os.path.abspath(__file__))
UA = {"User-Agent": "Mozilla/5.0 (compatible; research-bot)"}
TODAY = dt.date.today(); CUT = TODAY - dt.timedelta(days=90)
def get(url):
    import time
    for i in range(4):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=UA), timeout=40) as r:
                return json.load(r)
        except Exception:
            if i == 3: raise
            time.sleep(4)
def d8(s): return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
ENT = re.compile(r"\b(LLC|L\.L\.C|INC|CORP|CORPORATION|CO|COMPANY|LTD|LP|LLP)\b\.?", re.I)
def commodity(t):
    t = t.upper()
    if "ROASTER" in t: return "Coffee"
    if "ALUMIN" in t: return "Aluminum"
    if "COPPER" in t: return "Copper"
    if "STEEL" in t: return "Steel"
    if "PRECIOUS" in t: return "Precious metals"
    if any(k in t for k in ["METAL","FOUNDRY","CASTING","FABRICAT","SCRAP","SMELT"]): return "Mixed metals"
    return None
def clear(t):
    """Name must clearly show a roaster or a metals business (recycler only if metal/scrap named)."""
    t = t.upper()
    if any(k in t for k in ["TIRE","CIGAR","PRECIOUS METALS","GROUNDSWELL","JEWEL","DIAMOND","MOODY","TIMBER","FORESTRY"]): return False
    if "RECYCL" in t and not any(k in t for k in ["METAL","SCRAP","ALUMIN","STEEL"]): return False
    return commodity(t) is not None
out, status = [], {}

# 1. openFDA coffee recalls
try:
    q = urllib.parse.quote(f'product_description:coffee AND report_date:[{(TODAY-dt.timedelta(days=120)).strftime("%Y%m%d")} TO {TODAY.strftime("%Y%m%d")}]')
    n = 0
    for r in get(f"https://api.fda.gov/food/enforcement.json?search={q}&limit=100&sort=report_date:desc")["results"]:
        date = d8(r.get("recall_initiation_date") or r["report_date"])
        if dt.date.fromisoformat(date) < CUT: continue
        out.append(dict(company=r["recalling_firm"].strip(), country="United States", region=r.get("state"), city=r.get("city"),
            date=date, published=d8(r["report_date"]), commodity="Coffee",
            what=f"Started a {r.get('classification','')} recall of a coffee-containing food product (FDA record; background, not a finding of fault).",
            usd=None, source="openFDA food enforcement", kind="recall",
            url=f"https://api.fda.gov/food/enforcement.json?search=recall_number:%22{r['recall_number']}%22"))
        n += 1
    status["openFDA"] = n
except Exception as e: status["openFDA"] = f"failed: {e}"

# 2. Chicago licences (roasters, foundries, metal recyclers, fabricators, manufacturers)
try:
    kw = ["ROASTER","FOUNDRY","SCRAP","METAL","STEEL","ALUMIN","COPPER","FABRICAT","RECYCL","CASTING"]
    cond = " OR ".join(f"upper(doing_business_as_name) like '%{k}%' OR upper(legal_name) like '%{k}%'" for k in kw)
    url = "https://data.cityofchicago.org/resource/r5kz-chrr.json?" + urllib.parse.urlencode({"$where": f"date_issued>'{CUT.isoformat()}' AND ({cond})", "$limit": 800, "$order": "date_issued DESC"})
    n = 0; seen = set()
    for r in get(url):
        name = (r.get("legal_name") or "").strip(); dba = (r.get("doing_business_as_name") or "").strip()
        lic = r.get("license_description") or ""
        text = name + " " + dba
        if not ENT.search(text) or not clear(text): continue
        if lic == "Retail Food Establishment" and "ROASTER" not in text.upper(): continue
        if (name, lic) in seen: continue
        seen.add((name, lic))
        out.append(dict(company=name.title() if name.isupper() else name, country="United States", region="IL", city=(r.get("city") or "Chicago").title(),
            date=r["date_issued"][:10], published=r["date_issued"][:10], commodity=commodity(text),
            what=f"Was issued a City of Chicago '{lic}' licence, trading as {dba or name}.",
            usd=None, source="City of Chicago Business Licenses (Socrata)", kind="licence",
            url=f"https://data.cityofchicago.org/resource/r5kz-chrr.json?id={r['id']}"))
        n += 1
    status["chicago_licences"] = n
except Exception as e: status["chicago_licences"] = f"failed: {e}"

# 3. Oregon new business registrations (companies only)
try:
    kw = ["ROASTER","FOUNDRY","SCRAP","METAL WORKS","METALWORKS","FABRICAT","CASTING","SMELT","STEEL","ALUMIN"]
    cond = " OR ".join(f"upper(business_name) like '%{k}%'" for k in kw)
    url = "https://data.oregon.gov/resource/esjy-u4fc.json?" + urllib.parse.urlencode({"$where": f"registry_date>'{CUT.isoformat()}' AND ({cond})", "$limit": 2000, "$order": "registry_date DESC"})
    rows = get(url); by = {}
    for r in rows:
        by.setdefault(r["registry_number"], []).append(r)
    n = 0
    for rn, rs in by.items():
        r0 = rs[0]; et = r0.get("entity_type", "")
        if not any(k in et for k in ["LIMITED LIABILITY", "CORPORATION", "LIMITED PARTNERSHIP"]): continue
        if not clear(r0["business_name"]): continue
        loc = next((x for x in rs if x.get("associated_name_type") == "PRINCIPAL PLACE OF BUSINESS"), r0)
        out.append(dict(company=r0["business_name"].title(), country="United States", region="OR", city=(loc.get("city") or "").title() or None,
            date=r0["registry_date"][:10], published=r0["registry_date"][:10], commodity=commodity(r0["business_name"]),
            what=f"Registered a new {et.lower()} with the Oregon Secretary of State.",
            usd=None, source="Oregon Secretary of State new business registrations (Socrata)", kind="licence",
            url=f"https://data.oregon.gov/resource/esjy-u4fc.json?registry_number={rn}"))
        n += 1
    status["oregon_registrations"] = n
except Exception as e: status["oregon_registrations"] = f"failed: {e}"

u = {}
for x in out: u.setdefault((x['company'].lower(), x['date']), x)
out = list(u.values())
out.sort(key=lambda x: x["date"], reverse=True)
json.dump(out[:80], open(__import__("sys").argv[1], "w"), indent=1)
print(len(out), status)
