"""Turn business postcodes into map positions with open data. Writes WORK/geo.json: {postcode: [lat, lon, town, region]}.
UK: postcodes.io (ONS Postcode Directory, Open Government Licence). Canada: GeoNames postal file, first three characters (CC BY 4.0).
Usage: python -I build/geocode.py WORK_DIR"""
import json, sys, urllib.request, zipfile, io, re, os
W = sys.argv[1]; pcs = json.load(open(W + '/postcodes.json')); geo = {}
UA = {'User-Agent': 'postcode-lookup/1.0', 'Content-Type': 'application/json'}
def get(u, body=None): return urllib.request.urlopen(urllib.request.Request(u, data=json.dumps(body).encode() if body else None, headers=UA), timeout=60).read()
uk = [p for p in pcs if not re.match(r'^[A-Z]\d[A-Z] ?\d[A-Z]\d$', p)]; ca = [p for p in pcs if p not in set(uk)]
town = lambda r: next((r[k] for k in ('post_town', 'admin_district') if r.get(k)), '')
miss = []
for i in range(0, len(uk), 100):
    for x in json.loads(get('https://api.postcodes.io/postcodes', {'postcodes': uk[i:i + 100]}))['result']:
        r = x['result']; k = x['query'].replace(' ', '')
        if r and r.get('latitude'): geo[k] = [round(r['latitude'], 3), round(r['longitude'], 3), re.sub(r', City of$|^City of ', '', town(r)), r.get('region') or r.get('country') or '']
        else: miss.append(x['query'])
z = zipfile.ZipFile(io.BytesIO(get('http://download.geonames.org/export/zip/CA.zip'))); fsa = {}
for l in z.read('CA.txt').decode().splitlines():
    p = l.split('\t'); fsa[p[1]] = (round(float(p[9]), 3), round(float(p[10]), 3))
for p in ca:
    if p[:3] in fsa: geo[p.replace(' ', '')] = [*fsa[p[:3]], '', '']
json.dump(geo, open(W + '/geo.json', 'w')); print('uk', len(uk), 'ca', len(ca), 'placed', len(geo), 'missed', len(miss), miss[:12])
