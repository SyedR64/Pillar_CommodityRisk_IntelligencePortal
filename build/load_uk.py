import zipfile,re,collections,pickle,sys
R=sys.argv[1]; OUT=sys.argv[2]
FAM=[('Aluminum',('7601','7602','7603','7604','7605','7606','7607','7608')),('Copper',('2603','7401','7402','7403','7404','7405','7406','7407','7408','7409','7410','7411')),
('Nickel',('7501','7502','7503','7504','7505','7506','7507')),('Lead',('2607','7801','7802','7804','7806')),('Zinc',('2608','7901','7902','7903','7904','7905')),('Tin',('8001','8002','8003')),
('Steel',('7204','7206','7207','7208','7209','7210','7211','7212','7213','7214','7215','7216','7217','7218','7219','7220','7221','7222','7223','7224','7225','7226','7227','7228','7229')),
('Precious metals',('7106','7108','7110','7112')),('Battery metals',('282520','283691','282200','283324','283329','8105','284190')),('Coffee',('090111','090112','090121','090122'))]
def fam(c):
    for f,ps in FAM:
        if c.startswith(ps): return f
# The register wraps long names at 28 characters by inserting a space, sometimes in the middle of a word. Words seen in
# unwrapped names decide: if both halves are words of their own the space stays, otherwise the halves are joined.
VOC=collections.Counter()
def join(n):
    if len(n)>29 and n[28]==' ' and n[27]!=' ' and n[29]!=' ':
        l=re.split(r'[ ]',n[:28])[-1]; r=re.split(r'[ ]',n[29:].strip())[0]
        if VOC[(l+r).upper().strip('.,()')]<2 and VOC[l.upper().strip('.,()')]>=2 and VOC[r.upper().strip('.,()')]>=2: return n
        return n[:28]+n[29:]
    return n
zs=['importers_jul-dec25archive.zip','importers_jan-jun26archive.zip','importers_jul-dec26archive.zip','importers2610.zip']
for z in zs:
    zf=zipfile.ZipFile(f'{R}/{z}')
    for n in zf.namelist():
        with zf.open(n) as fh:
            for line in fh:
                q=line.decode('latin-1').split('\t')
                if len(q)>2 and len(q[2].strip())<28: VOC.update(w.strip('.,()') for w in q[2].upper().split())
T={}; months=set(); totals=collections.Counter()
for z in zs:
    zf=zipfile.ZipFile(f'{R}/{z}')
    for n in zf.namelist():
        with zf.open(n) as fh:
            for line in fh:
                p=line.decode('latin-1').rstrip('\r\n').split('\t')
                if len(p)<10: continue
                m=p[0].strip(); months.add(m)
                raw=join(p[2])
                name=re.sub(r'\s+',' ',raw).strip()
                codes=[c.strip() for c in p[9:] if c.strip()]
                key=re.sub(r'[^A-Z0-9]','',name.upper())
                t=T.get(key)
                hit={}
                for c in codes:
                    f=fam(c)
                    if f: hit.setdefault(f,set()).add(c[:6])
                if not hit and t is None: 
                    continue
                if t is None: t=T[key]={'name':name,'addr':[x.strip() for x in p[3:8] if x.strip()],'pc':re.sub(r'\s+',' ',p[8]).strip(),'m':{},'n':{}}
                t['name']=name; t['addr']=[x.strip() for x in p[3:8] if x.strip()]; t['pc']=re.sub(r'\s+',' ',p[8]).strip()
                t['n'][m]=t['n'].get(m,0)+len(codes)
                for f,cs in hit.items(): t['m'].setdefault(f,{}).setdefault(m,set()).update(cs)
print(sorted(months),len(T))
pickle.dump((sorted(months),T),open(OUT,'wb'))
for f,_ in FAM:
    k=[t for t in T.values() if f in t['m']]
    act=[t for t in k if any(m>='202608' for m in t['m'][f])]
    steady=[t for t in act if len(t['m'][f])>=12]
    print(f,len(k),'active3m',len(act),'12+of16',len(steady))
