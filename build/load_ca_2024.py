import zipfile, struct, re, pickle, collections, sys
RAW,WORK=sys.argv[1],sys.argv[2]   # folder of downloads, work folder
b=zipfile.ZipFile(RAW+'/ca2024.xls').read('xl/worksheets/sheet1.bin'); L=len(b); i=0
def recs():
    global i
    while i<L:
        t=b[i]; i+=1
        if t&0x80: t=(t&0x7f)|(b[i]&0x7f)<<7; i+=1
        n=0
        for s in range(4):
            x=b[i]; i+=1; n|=(x&0x7f)<<(7*s)
            if not x&0x80: break
        yield t,i,n; i+=n
rows=[];cur={}
for t,o,n in recs():
    if t==0:
        if cur: rows.append(cur)
        cur={}
    elif t==6:
        c,=struct.unpack_from('<I',b,o); k,=struct.unpack_from('<I',b,o+8); cur[c]=b[o+12:o+12+2*k].decode('utf-16le','replace')
    elif t==62:
        c,=struct.unpack_from('<I',b,o); k,=struct.unpack_from('<I',b,o+9); cur[c]=b[o+13:o+13+2*k].decode('utf-16le','replace')
    elif t==5: cur[struct.unpack_from('<I',b,o)[0]]=struct.unpack_from('<d',b,o+8)[0]
    elif t==2:
        c,=struct.unpack_from('<I',b,o); r,=struct.unpack_from('<I',b,o+8); v=(r>>2) if r&2 else struct.unpack('<d',struct.pack('<Q',(r&~3)<<32))[0]; cur[c]=v/100 if r&1 else v
if cur: rows.append(cur)
print(len(rows),rows[:4])
C=pickle.load(open(WORK+'/ca.pkl','rb')); n=hit=0
for r in rows:
    c=re.sub(r'\.0$','',str(r.get(0,''))).strip()
    if not re.match(r'^\d{5,10}$',c): continue
    c=c.zfill(6)[:6]; nm=str(r.get(1,'')).strip()
    if not nm: continue
    n+=1
    if c[:2] in('72','74','75','76','78','79','80','71','26','28','81') or c.startswith('0901'):
        hit+=1; k=re.sub(r'[^A-Z0-9]','',nm.upper())
        o=C.setdefault(k,{'name':'','city':'','prov':'','pc':'','y':{}})
        g=lambda j:str(r.get(j,'')).strip()
        o['name'],o['city'],o['prov'],o['pc']=nm,g(2),g(3),g(5); o['y'].setdefault(2024,set()).add(c)
print(n,hit,len(C))
if hit>1000: pickle.dump(C,open(WORK+'/ca.pkl','wb'))
print(collections.Counter(tuple(sorted(t['y'])) for t in C.values()))
