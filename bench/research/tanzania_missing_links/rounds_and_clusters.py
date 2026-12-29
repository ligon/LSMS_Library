"""Households that skipped a round, and links whose `v` changes.  BUILDS: folder with head1/sample.pkl (change 1, build_tables.py)."""
from simulate import *; import pickle,subprocess,re
for V in 'AB':
  new,why,kind=run(V); print('variant',V)
  # skipped rounds: the head of an earlier household is seen in no interviewed household of the round(s) between, and heads a later one
  print('SKIPPED ROUNDS (not in the 977)')
  for a,b_ in ((0,2),(1,3),(0,3)):
      mid={u for k in COV if W.index(k[0]) in range(a+1,b_) for u in P[k]}; first={}
      for s in W[:b_]: first.update({new[k]:k for k in COV if k[0]==s})
      hp=[(p,k) for p,k in head_pairs(W[a],W[b_]) if heads(p)[0] not in mid]; eq=[x for x in hp if new[x[0]]==new[x[1]]]; miss=[x for x in hp if x not in eq]
      held={new[k] for k in COV if W.index(k[0]) in range(a+1,b_+1)}
      print(W[a],W[b_],'head pairs',len(hp),'same id',len(eq),'different',len(miss),'of these: later household has a new id and the earlier id is not used since',sum(new[k] not in first and new[p] not in held for p,k in miss), [(p[1],k[1],new[k],'held in between or now by '+str([x[1] for x in COV if W.index(x[0]) in range(a+1,b_+1) and new[x]==new[p]]) if new[p] in held else 'free') for p,k in miss])
new=run('A')[0]
# cluster numbers
s=pickle.load(open(os.environ['BUILDS']+'/head1/sample.pkl','rb')).reset_index()[['i','t','v']]; v={(t,i):x for i,t,x in zip(s.i,s.t,s.v)}
for nm,m in (('change 1',ser),('A',new),('B',run('B')[0])):
    o=[]
    for a,b_ in zip(W[1:],W[2:]):
        q={m[k]:k for k in COV if k[0]==a}; L=[(q[m[k]],k) for k in COV if k[0]==b_ and m[k] in q]; x=[(v.get((p[0],ser[p])),v.get((k[0],ser[k]))) for p,k in L]; x=[z for z in x if not pd.isna(z[0]) and not pd.isna(z[1])]; o.append((b_,len(L),'with v',len(x),'changed',sum(str(i)!=str(j) for i,j in x)))
    print(nm,o)
