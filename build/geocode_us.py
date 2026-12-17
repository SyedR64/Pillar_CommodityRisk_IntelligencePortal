"""Map positions for the SBA and EPA firms, from the US Census Bureau's address geocoder.
python build/geocode_us.py LEADS_JSON WORK_DIR   writes WORK_DIR/us_spots.json. Run the build once before and once after."""
import csv, io, json, sys, urllib.request, uuid
L = json.load(open(sys.argv[1])); c = {k: i for i, k in enumerate(L['cols'])}
buf = io.StringIO(); w = csv.writer(buf)
for r in L['rows']:
    if r[c['src']] in ('sba', 'epa') and r[c['addr']]:
        street, city, rest = r[c['addr']].rsplit(', ', 2); w.writerow([r[0], street, city, *rest.split(' ', 1)])
b = uuid.uuid4().hex
body = f'--{b}\r\nContent-Disposition: form-data; name="benchmark"\r\n\r\nPublic_AR_Current\r\n--{b}\r\nContent-Disposition: form-data; name="addressFile"; filename="a.csv"\r\nContent-Type: text/csv\r\n\r\n{buf.getvalue()}\r\n--{b}--\r\n'
q = urllib.request.Request('https://geocoding.geo.census.gov/geocoder/locations/addressbatch', body.encode(), {'Content-Type': f'multipart/form-data; boundary={b}'})
out = {}
for r in csv.reader(io.StringIO(urllib.request.urlopen(q, timeout=300).read().decode())):
    if len(r) > 5 and r[2] == 'Match': lon, lat = r[5].split(','); out[r[0]] = [round(float(lat), 3), round(float(lon), 3)]
json.dump(out, open(sys.argv[2] + '/us_spots.json', 'w')); print(len(out), 'placed of', buf.getvalue().count('\n'))
