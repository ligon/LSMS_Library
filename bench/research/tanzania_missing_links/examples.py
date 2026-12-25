"""Head numbers that agree while sex or age does not, and worked examples (number* = head)."""
from simulate import *
nA=run('A')[0]; nB=run('B')[0]
print('HEAD NUMBER SAME, SEX OR AGE NOT')
for a,b_ in zip(W[1:],W[2:]):
    now={u:k for k in COV if k[0]==b_ for u in heads(k)}; bad=[]
    for p in COV:
        if p[0]!=a: continue
        u=heads(p)[0]
        if u in now and not fit(P[p][u],P[now[u]][u]): bad.append((p,now[u]))
    un=[x for x in bad if nA[x[0]]!=nA[x[1]]]; print(b_,len(bad),'not linked after A',len(un),[(p[1],k[1],share(p,k),len(P[p]),[round(x,1) if not isinstance(x,(str,bool)) else x for x in P[p][heads(p)[0]]+P[k][heads(k)[0]]]) for p,k in un])
def show(title,ks):
    print('\n'+title)
    for k in ks:
        ps=P.get(k,{}); print('  ',k[0],k[1],'change 1:',ser[k],'| A:',nA[k],'| B:',nB[k],'| cover names',prev.get(k,('',''))[1],'| persons',' '.join(f'{u}{"*" if v[2] else ""}' for u,v in sorted(ps.items())))
def fam(*us): return sorted(k for k in COV if set(us)&set(P[k]))
show('A 2010-11 split-off, all rounds',fam(*heads((W[1],'5502018021006807')))) if (W[1],'5502018021006807') in COV else None
show('A into 2014-15',fam(*heads((W[2],'0003-010'))))
show('B 0059-001',[k for k in COV if set(P[k])&set(P[(W[1],'0104031001017402')])])
show('B 1556-001',sorted(k for k in COV if set(P[k])&set(P[(W[0],'09020013500018')])))
show('C 1604/1605',sorted(k for k in COV if set(P[k])&set(P[(W[1],'0902016003011501')]) or set(P[k])&set(P[(W[1],'0902016003011502')])))
show('C 0414',sorted(k for k in COV if set(P[k])&set(P[(W[2],'1832-005')]) or set(P[k])&set(P[(W[2],'1832-001')])))
show('self-resolving 0316',sorted(k for k in COV if set(P[k])&set(P[(W[3],'0316-001')])))
# B: size of what is lost
x=[]
for k in COV:
    if nB[k]!=nA[k] and k[0]==W[2]:
        q=next(z for z in COV if z[0]==W[0] and ser[z]==ser[k]); p=next(z for z in COV if z[0]==W[1] and nB[z]==nB[k]); x.append((share(q,k)/len(P[q]),share(p,k)/len(P[p]),p[1][-2:]))
import statistics as st; print('B 2012-13',len(x),'share of the 2008-09 members found again, median',round(st.median(a for a,_,_ in x),2),'of the 2010-11 members',round(st.median(b for _,b,_ in x),2),collections.Counter(c for *_,c in x), 'was the parent interviewed in 2010-11 under 01:',sum((W[1],ser[k]+'01') in COV for k in COV if nB[k]!=nA[k] and k[0]==W[2]))
