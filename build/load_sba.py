"""US small business loans to metal and coffee firms, from the Small Business Administration's 7(a) loan file.
python build/load_sba.py WORK_DIR   writes WORK_DIR/sba.json (the rows whose industry code is metals, scrap or coffee)."""
import csv, io, json, sys, urllib.request
URL = 'https://data.sba.gov/sites/default/files/uploaded_resources/FOIA_7a_FY2020_Present_asof_260930.csv'   # renamed every quarter: see data.sba.gov/en/dataset/7-a-504-foia
CODES = ('3311', '3312', '3313', '3314', '3315', '332112', '332111', '33592', '423510', '423930', '311920')
with urllib.request.urlopen(urllib.request.Request(URL, headers={'User-Agent': 'research-client'}), timeout=120) as r:
    rows = [x for x in csv.DictReader(io.TextIOWrapper(r, encoding='utf-8', errors='replace', newline='')) if (x['NaicsCode'] or '').startswith(CODES)]
json.dump(rows, open(sys.argv[1] + '/sba.json', 'w'))
print(len(rows), 'loans')
