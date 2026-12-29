from worked_examples import *
print('--- 0598-001 -> 0152-001'); show((R3,'0596-001'),(R3,'0597-001'),(R3,'0598-001'),(R4,'0151-001'),(R4,'0152-001'))
print('--- add only'); show((W[1],'0801020318005502'),(R3,'1368-001'),(W[1],'5302006001001402'),(R3,'3631-001'))
x=X['extb']; print(x[x.y4_hhid=='0152-001'].to_string()); y=X['r3b']; print(y[y.y3_hhid=='0598-001'].to_string())
six='0842-002 0886-009 1308-107 1624-004 2706-104 3765-004'.split()
for n in ('cut','add'):
    c=pd.read_csv(D+f'../out/changed_{n}.csv',dtype=str); Nn=json.load(open(D+f'../out/updated_ids_{n}.json')); w=served(Nn)
    print(n,'six in the changed list',[s for s in six if s in set(c.raw_id)|set(c.old_served_id)|set(c.new_served_id)],'| served by another household in any round',[(s,[k for k,i in w.items() if i==s]) for s in six if any(i==s for i in w.values())],'| raw number of another round',[(s,[k for k in H if k[1]==s]) for s in six if any(k[1]==s for k in H)])
