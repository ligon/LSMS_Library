"""Faults put into panel_ids.py and the committed JSON, one at a time; run from the top of a scratch clone."""
import subprocess,sys,json,os,re,csv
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
def undo_eight(u,p):
    for r in csv.DictReader(open('bench/research/tanzania_missing_links/results/changed_ids_eight.csv')):
        t,h,i=r['round'],r['raw_id'],r['old_served_id']; put(u,p,t,h,None if i==h else i,{'2012-13':'2010-11','2014-15':'2012-13','2019-20':'2014-15'}[t])
        if i=='Y3-'+h: p.pop(f'{t},{h}')
def swap(u,p,t,a,b): x,y=u[t][a],u[t][b]; put(u,p,t,a,y); put(u,p,t,b,x)
M={
'repair: 2012-13 households that share a 2014-15 id are left':src("if other is not None and not share(k, other):","if False:"),
'repair: the rightful continuation does not get the id back':src("if heir is not None and heir[0] == wave:","if False:"),
'repair: households with nobody in common keep the id':src("if before is not None and not share(before, k):","if False:"),
'repair: a link needs two shared persons':src("return bool(persons[a] & persons[b])","return len(persons[a] & persons[b]) > 1"),
'repair: 2014-15 is not repaired':src("enumerate(ROUNDS[2:], start=2):\n        last = {}                                    # id -> the household that last held it\n        for t in ROUNDS[:n]:\n            last.update({served[k]: k for k in persons if k[0] == t})\n        todo","enumerate(ROUNDS[2:3], start=2):\n        last = {}\n        for t in ROUNDS[:n]:\n            last.update({served[k]: k for k in persons if k[0] == t})\n        todo"),
'repair: a held id is taken by a reused number':src("new if new and new not in in_2012 else","new if new else"),
'repair: a finished round is reopened':src("if heir is not None and heir[0] == wave:","if heir is not None:"),
'head: not applied':src("served = follow_head(repair_2008_15(linkage_08, persons, previous),\n                         heads_2008_15(roster_08, members), members, previous)","served = repair_2008_15(linkage_08, persons, previous)"),
'head: only where no older household is linked (variant A)':src("if k and (same_person","if k and before[k] is None and (same_person"),
'head: sex and age not looked at':src("return a == b and not (sex_a and sex_b and sex_a != sex_b) and not abs(age_b - age_a - 2) > 10","return a == b"),
'head: age not moved on by two years':src("abs(age_b - age_a - 2) > 10","abs(age_b - age_a) > 10"),
'head: a missing sex counts against it':src("(sex_a and sex_b and sex_a != sex_b)","(sex_a != sex_b)"),
'head: a missing age counts against it':src("not abs(age_b - age_a - 2) > 10","abs(age_b - age_a - 2) <= 10"),
'head: not into 2014-15':src("k = headed.get(heads[p][0])","k = headed.get(heads[p][0]) if n == 2 else None"),
'head: a later household does not follow the one before':src("out.update({k: out[p] for k, p in before.items() if p})","out.update({k: served[p] for k, p in before.items() if p})"),
'head: label as released':src("head = roster[text(roster['hb_05']) == 'HEAD']","head = roster[roster['hb_05'] == 'HEAD']"),
'head: two heads accepted':src("if k in out or (k[0], person) in seen:","if False:"),
'head: a household without head accepted':src("if out.keys() != members.keys():","if False:"),
'head: a household on no cover is not left out':src("        if k not in members:\n            continue\n",""),
'head: people of a household on no cover are not left out':src("if (ROUNDS[int(r) - 1], h) in out:","if True:"),
'eight: not linked':src("or previous.get(k) == p and others_agree(members[p], members[k])","or False"),
'eight: the cover is not asked':src("previous.get(k) == p and others_agree","others_agree"),
'eight: nobody else is asked':src("previous.get(k) == p and others_agree(members[p], members[k])","previous.get(k) == p"),
'eight: sex and age of the others not looked at':src("return any(same_person((u, *earlier[u]), (u, *later[u])) for u in earlier.keys() & later.keys())","return len(earlier.keys() & later.keys()) > 1"),
'moved: the head of 0502-001 is not followed':src("    linkage_19 = follow_moved_head(linkage_19, roster_08, roster_19,\n                                   get_dataframe('../2019-20/Data/npssdd.panel.key.dta'))\n",""),
'moved: the other household keeps the id too':src("linkage = linkage[linkage['previous_i'].ne(former) | linkage['i'].eq(household)].copy()","pass"),
'moved: the evidence is not checked':src("if where.get((former, head_14.get(former)), ('', None)) != (household, head_19.get(household)):","if False:"),
'moved: being there is enough, head or not':src("!= (household, head_19.get(household)):","[0] != household:"),
'moved: a household without a link accepted':src("if linkage['i'].eq(household).sum() != 1:","if False:"),
'moved: the head of another round is taken':src("(roster_08['round'] == 4) & ",""),
'link: two households with one id accepted':src("if len(ids) != len(set(ids)):","if False:"),
'link: a prefixed id passed on is no link':src("if t == ROUNDS[2] and i == REUSED_PREFIX + h}","if i.startswith(REUSED_PREFIX)}"),
'link: a 2014-15 household with a prefixed number is left out':src("if served[(t, h)] != h and not (t == ROUNDS[2] and h in prefixed)]","if served[(t, h)] != h and h not in prefixed]"),
'source: corrected round 3 numbers ignored':src("{'1875-105': '1877-001', '2431-105': '2432-006'}","{}"),
'source: 2020-21 head label as released':src("return roster.assign(**{head_var: label})","return roster"),
'json: one reused number back':js(lambda u,p:put(u,p,'2012-13','0072-003',None)),
'json: 0771-001 back to the exception':js(lambda u,p:put(u,p,'2012-13','0771-001','07010080050024','2010-11')),
'json: 0059-001 back to its 2008-09 id':js(lambda u,p:put(u,p,'2012-13','0059-001','01040310010174','2010-11')),
'json: a missing link back':js(lambda u,p:put(u,p,'2012-13','3923-001','55020180210068-s02','2010-11')),
'json: a missing link into 2014-15 back':js(lambda u,p:put(u,p,'2014-15','0004-001',None)),
'json: the eight are not linked':js(undo_eight),
'json: one of the eight is not linked':js(lambda u,p:put(u,p,'2012-13','2304-001','14010100220009-s03','2010-11')),
'json: the moved head of 2019-20 is not followed':js(lambda u,p:(put(u,p,'2019-20','0503-001-001','1301002003014503','2014-15'),put(u,p,'2019-20','0502-001-002','13010020030145','2014-15'))),
'json: the household he left has the other id':js(lambda u,p:put(u,p,'2019-20','0502-001-002','1301002003014503','2014-15')),
'json: two linked 2012-13 households swapped':js(lambda u,p:swap(u,p,'2012-13',*[h for h,i in u['2012-13'].items() if len(i)==14][100:102])),
'json: an id that is also a raw number of the same round':js(lambda u,p:put(u,p,'2014-15','0004-001','0011-001','2012-13')),
'json: a prefixed number written as a link':js(lambda u,p:p.update({'2012-13,0072-003':'2010-11,Y3-0072-003'})),
}
def run(*a):
    o=subprocess.run([sys.executable,'-m','pytest','-q','--tb=no','-p','no:cacheprovider',T,*a],capture_output=True,text=True).stdout
    return re.findall(r'^\d+ (?:passed|failed).*$|^.*(?:passed|failed).* in .*$',o,re.M)[-1:], [re.sub('.*::','',l) for l in re.findall(r'^FAILED (.*?)(?: - .*)?$',o,re.M)]
print('unchanged',run()[0],flush=True)
for n,g in M.items():
    if len(sys.argv)>1 and sys.argv[1] not in n: continue
    g(); a,fa=run('-m','not requires_s3'); b,fb=run('-m','requires_s3'); print(('KILLED ' if fa or fb else 'SURVIVED ')+n,'| no data:',len(fa),fa[:3],'| data:',len(fb),fb[:3],flush=True)
    subprocess.check_call(['git','checkout','-q','--',D])
