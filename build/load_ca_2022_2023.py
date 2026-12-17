import csv,sys,io,pickle,collections,re
sys.path.insert(0,'/nope')
import sys
R,WORK=sys.argv[1],sys.argv[2]   # folder of downloads, work folder
import openpyxl
from pyxlsb import open_workbook
def rows22():
    for r in csv.reader(open(R+'/ca2022.csv',encoding='utf-8-sig')): yield r
def rows23():
    wb=openpyxl.load_workbook(R+'/ca2023.xlsx',read_only=True,data_only=True)
    for r in wb.worksheets[0].iter_rows(values_only=True): yield [('' if x is None else str(x)) for x in r]
def rows24():
    with open_workbook(R+'/ca2024.xls') as wb:
        with wb.get_sheet(1) as sh:
            for r in sh.rows(): yield [('' if c.v is None else str(c.v)) for c in r]
out=collections.defaultdict(lambda:{'name':'','city':'','prov':'','pc':'','y':{}})
for y,fn in ((2022,rows22),(2023,rows23),(2024,rows24)):
    n=0
    for i,r in enumerate(fn()):
        if i<2 and y!=2022: print(y,r[:8])
        c=re.sub(r'\.0$','',r[0]).zfill(6)
        if not c.isdigit(): continue
        n+=1
        ch=c[:2]
        if ch in('72','74','75','76','78','79','80','71','26','28','81') or c.startswith('0901'):
            k=re.sub(r'[^A-Z0-9]','',r[1].upper())
            o=out[k]; o['name'],o['city'],o['prov'],o['pc']=r[1].strip(),r[2].strip(),r[3].strip(),r[5].strip()
            o['y'].setdefault(y,set()).add(c)
    print(y,n)
pickle.dump(dict(out),open(WORK+'/ca.pkl','wb')); print(len(out))
