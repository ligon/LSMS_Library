"""Faults put into panel_ids.py and the committed JSON, one at a time; run from the top of a scratch clone."""
import subprocess,sys,json,os,re
D='lsms_library/countries/Tanzania/_/'; T='tests/test_gh2425_tanzania_panel_links.py'
def src(a,b,f='panel_ids.py'):
    def g():
        s=open(D+f).read(); assert s.count(a)==1,(s.count(a),a); open(D+f,'w').write(s.replace(a,b))
    return g
def js(fn):
    def g():
        u=json.load(open(D+'updated_ids.json')); p=json.load(open(D+'panel_ids.json')); fn(u,p); json.dump(u,open(D+'updated_ids.json','w')); json.dump(p,open(D+'panel_ids.json','w'))
    return g
def put(u,p,t,h,i,prev=None):
    if i is None: u[t].pop(h,None); p.pop(f'{t},{h}',None)
    else: u[t][h]=i; p[f'{t},{h}']=(p.get(f'{t},{h}') or f'{prev},').split(',')[0]+','+i
def swap(u,p,t,a,b): x,y=u[t][a],u[t][b]; put(u,p,t,a,y); put(u,p,t,b,x)
M={
'rule: 2012-13 households that share a 2014-15 id are left':src("if other is not None and not share(k, other):","if False:"),
'rule: the rightful continuation does not get the id back':src("if heir is not None and heir[0] == wave:","if False:"),
'rule: always the previous household id (adds missing links)':src("return served[p] if served[p] != p[1] or today[p] == today[k] else None","return served[p]"),
'rule: parent and child linked today do not move together':src("served[p] != p[1] or today[p] == today[k]","served[p] != p[1]"),
'rule: a link needs two shared persons':src("return bool(persons[a] & persons[b])","return len(persons[a] & persons[b]) > 1"),
'rule: 2014-15 is not repaired':src("enumerate(ROUNDS[2:], start=2)","enumerate(ROUNDS[2:3], start=2)"),
'rule: compares with the last round only':src("for t in ROUNDS[:n]:","for t in ROUNDS[n-1:n]:"),
'rule: no refusal of two households with one id':src("if len(ids) != len(set(ids)):","if False:"),
'rule: exception not made':src(" and SAME_PEOPLE_NEW_NUMBERS.get(k) != before:",":"),
'rule: exception not checked':src("if share(before, k) or served[k] != served[before]:","if False:"),
'source: corrected round 3 numbers ignored':src("{'1875-105': '1877-001', '2431-105': '2432-006'}","{}"),
'source: head label as released':src("return roster.assign(**{head_var: label})","return roster"),
'source: 2020-21 roster not passed through the label step':src("roster_20 = with_head_label(get_dataframe('../2020-21/Data/hh_sec_b.dta'))","roster_20 = get_dataframe('../2020-21/Data/hh_sec_b.dta')"),
'json: one reused number back':js(lambda u,p:put(u,p,'2012-13','1100-001' if '1100-001' in u['2012-13'] and u['2012-13']['1100-001'].startswith('Y3') else sorted(h for h,i in u['2012-13'].items() if i.startswith('Y3'))[5],None)),
'json: one rank slip back (0825-001)':js(lambda u,p:put(u,p,'2012-13','0825-001','07010100710045','2010-11')),
'json: the 2020-21 family back':js(lambda u,p:(put(u,p,'2020-21','2450-001-01',None),put(u,p,'2020-21','2446-001-03','2450-001','2014-15'))),
'json: two linked 2012-13 households swapped':js(lambda u,p:swap(u,p,'2012-13',*[h for h,i in u['2012-13'].items() if len(i)==14][100:102])),
'json: a prefixed number written as a link':js(lambda u,p:p.update({'2012-13,1062-001':'2010-11,Y3-1062-001'})),
}
def run(*a):
    o=subprocess.run([sys.executable,'-m','pytest','-q','--tb=no','-p','no:cacheprovider',T,*a],capture_output=True,text=True).stdout
    return re.findall(r'^\d+ (?:passed|failed).*$|^.*(?:passed|failed).* in .*$',o,re.M)[-1:], [re.sub('.*::','',l) for l in re.findall(r'^FAILED (.*?)(?: - .*)?$',o,re.M)]
print('unchanged',run()[0],flush=True)
for n,g in M.items():
    g(); a,fa=run('-m','not requires_s3'); b,fb=run('-m','requires_s3'); print(('KILLED ' if fa or fb else 'SURVIVED ')+n,'| no data:',len(fa),fa[:3],'| data:',len(fb),fb[:3],flush=True)
    subprocess.check_call(['git','checkout','-q','--',D])
