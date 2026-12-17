import json,urllib.request,urllib.parse,time
import sys; SRC,WORK=sys.argv[1],sys.argv[2]   # file listing the 27 register datasets, work folder
src=json.dumps(json.load(open(SRC)))
import re
ids=list(dict.fromkeys(re.findall(r'd_[0-9a-f]{32}',src))); print(len(ids),flush=True)
out=[]; bad=[]
def call(u):
    for k in range(7):
        try: return json.load(urllib.request.urlopen(urllib.request.Request(u,headers={'User-Agent':'registry-lookup/1.0'}),timeout=60))
        except Exception as e:
            time.sleep(6*(k+1)); err=e
    raise err
for i in ids:
    for c in('46620','46651','46223'):
        off=0
        while True:
            u='https://data.gov.sg/api/action/datastore_search?'+urllib.parse.urlencode({'resource_id':i,'filters':json.dumps({'primary_ssic_code':c}),'limit':1000,'offset':off})
            try: r=call(u)['result']
            except Exception as e: bad.append((i,c,str(e))); break
            out+=r['records']; off+=1000
            if off>=r.get('total',0): break
            time.sleep(1.5)
        time.sleep(1.8)
    print(i,len(out),flush=True)
json.dump(out,open(WORK+'/sg_raw.json','w')); print('done',len(out),'bad',bad)
