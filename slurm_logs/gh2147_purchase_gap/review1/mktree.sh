#!/bin/bash
# mktree.sh NAME SHA [FILE:FUNC ...] -- git archive SHA into trees/NAME, then a
# no-op statement as the first statement of each FUNC (after its docstring).
set -euo pipefail
name=$1; sha=$2; shift 2
T=/local/job43405246/tmp/laneA/trees/$name
rm -rf $T; mkdir -p $T
git -C /local/job43405246/wt/valuation archive $sha | tar -x -C $T
for spec in "$@"; do
  f=${spec%%:*}; fn=${spec#*:}
  $PY -I - "$T/$f" "$fn" <<'P'
import sys, ast, pathlib
p = pathlib.Path(sys.argv[1]); s = p.read_text(); L = s.splitlines(keepends=True)
for n in ast.walk(ast.parse(s)):
    if isinstance(n, ast.FunctionDef) and n.name == sys.argv[2]:
        b = n.body
        first = b[1] if isinstance(b[0], ast.Expr) and isinstance(getattr(b[0], 'value', None), ast.Constant) else b[0]
        L.insert(first.lineno - 1, ' ' * first.col_offset + '_lane_probe_noop = 0\n'); break
else:
    raise SystemExit('no function ' + sys.argv[2])
p.write_text(''.join(L)); ast.parse(p.read_text()); print('noop in', sys.argv[2])
P
done
