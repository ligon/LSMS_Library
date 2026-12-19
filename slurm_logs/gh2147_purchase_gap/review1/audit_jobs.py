"""Which step ran each parity/empties job, its root, exit and fe_default time.
Reads the logs only (they are on scratch).  A job with no non-skipped log, or
one whose log does not end in 'exit 0', is listed as a problem."""
import glob, os, re
O = '/global/scratch/users/ligon/tmp/sue-compute/out'
PAR = ['Malawi', 'Burkina_Faso', 'Uganda', 'EthiopiaRHS', 'Nigeria', 'Niger', 'Mali', 'Panama',
       'Ethiopia', 'Senegal', 'GhanaSPS', 'Tanzania']
EMP = ['Uganda', 'EthiopiaRHS', 'Mali', 'Niger', 'Ethiopia']
steps = ['sue2147-r1pbA', 'sue2147-r1phA', 'sue2147-r1pbB', 'sue2147-r1phB', 'sue2147-r1x']
problems = []
for kind, cs in (('parity', PAR), ('emp', EMP)):
    for c in cs:
        row = []
        for arm in ('base', 'head'):
            ran = []
            for s in steps:
                f = f'{O}/{s}/{kind}-{arm}-{c}.log'
                if not os.path.exists(f):
                    continue
                t = open(f, errors='replace').read()
                if 'skipped: claimed' in t:
                    continue
                ex = re.findall(r'^exit (\d+)$', t, re.M)
                root = re.search(r'(sue2147r1-[a-z0-9-]+)', t)
                fe = re.search(r'^fe_default .* ([0-9.]+s)$', t, re.M)
                ran.append((s.replace('sue2147-', ''), root.group(1) if root else '?', ex[-1] if ex else 'running', fe.group(1) if fe else ''))
            if len(ran) != 1 or ran[0][2] != '0':
                problems.append((kind, arm, c, ran))
            row.append(f"{arm}: {ran}")
        print(kind, c, ' | '.join(row))
print('problems:', problems if problems else 'none')
