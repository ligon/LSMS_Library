"""Exercise the exact trusted Git admission on small invented commits."""
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile

HERE=Path(__file__).resolve().parent
spec=importlib.util.spec_from_file_location("_test_gate",HERE/"docs_fast_lane.py")
gate=importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)
DOC="docs/guide/feature.md"
ORG="lsms_library/countries/Uganda/_/CONTENTS.org"
SKILL=gate.PP_PH_SKILL
FENCE=chr(96)*3
BLOB={
 DOC: "# Guide\nA plain sentence.\n",
 ORG: "* Narrative\nOld prose.\n#+begin_src python\ncharge = 1\n#+end_src\n",
 SKILL: "---\nname: pp-ph\n---\nExample:\n"+FENCE+"python\n# Concatenate and drop people who left between rounds\nx = 1\n"+FENCE+"\n",
 "lsms_library/country.py":"value = 1\n",
 "lsms_library/countries/Uganda/_/food_items.org":"| A | B |\n",
 "docs/guide/unreviewed.md":"old unreviewed\n",
 ".github/workflows/pr-data-validation.yml":"name: required\n",
}

def setfile(root,p,data):
    dest=root/p
    dest.parent.mkdir(parents=True,exist_ok=True)
    if isinstance(data,bytes):
        dest.write_bytes(data)
    else:
        dest.write_text(data)

def git(root,*args):
    return subprocess.run(
        ["/usr/bin/git","-C",str(root),*args],check=True,capture_output=True,text=True,
        env={"PATH":"/usr/bin:/bin","GIT_CONFIG_NOSYSTEM":"1","GIT_CONFIG_GLOBAL":"/dev/null",
             "GIT_AUTHOR_NAME":"Test","GIT_AUTHOR_EMAIL":"test@example.com",
             "GIT_COMMITTER_NAME":"Test","GIT_COMMITTER_EMAIL":"test@example.com"}
    ).stdout.strip()

def text(path,data):
    return lambda root:setfile(root,path,data)

def edits(*fs):
    def f(root):
        for child in fs: child(root)
    return f

def make_symlink(root):
    (root/DOC).unlink()
    (root/DOC).symlink_to("unreviewed.md")

def make_rename(root):
    (root/DOC).rename(root/"docs/guide/feature-renamed.md")

def make_exec(root):
    (root/DOC).chmod(0o755)

cases = [
 ("guide prose","docs",text(DOC,"# Guide\nNew prose only.\n")),
 ("allowed country notes","docs",text(ORG,BLOB[ORG].replace("Old prose","New prose"))),
 ("skill example comment","docs",text(SKILL,BLOB[SKILL].replace("Concatenate and drop people who left between rounds","Concatenate visits and drop rows with no selected payload"))),
 ("runtime mixed in","full",edits(text(DOC,"Plain"),text("lsms_library/country.py","value = 2"))),
 ("unlisted documentation","full",text("docs/guide/unreviewed.md","new\n")),
 ("Org mapping input","full",text("lsms_library/countries/Uganda/_/food_items.org","| A | C |\n")),
 ("workflow and docs mixed","full",edits(text(DOC,"Text"),text(".github/workflows/pr-data-validation.yml","name: changed\n"))),
 ("symlink substitution","full",make_symlink),
 ("executable bit","full",make_exec),
 ("rename","full",make_rename),
 ("new Markdown file","full",text("docs/guide/another.md","new\n")),
 ("Org embedded source body","full",text(ORG,BLOB[ORG].replace("charge = 1","charge = 2"))),
 ("Org inline call","full",text(ORG,BLOB[ORG]+"\ncall_build()\n")),
 ("Org directive","full",text(ORG,BLOB[ORG]+'#+INCLUDE: "new.org"\n')),
 ("Markdown include/adaptor","full",text(DOC,BLOB[DOC]+"::: lsms_library.Country\n")),
 ("skill example real code","full",text(SKILL,BLOB[SKILL].replace("x = 1","x = 2"))),
 ("skill encoding cookie","full",text(SKILL,BLOB[SKILL].replace(FENCE+"python\n",FENCE+"python\n# -*- coding: latin-1 -*-\n").replace("x = 1","x = 'é'"))),
 ("Org documentation-only anchor","docs",text(ORG,BLOB[ORG].replace("* Narrative\n","* Narrative\n:PROPERTIES:\n:CUSTOM_ID: ordinary-link-anchor\n:END:\n"))),
 ("skill type comment","full",text(SKILL,BLOB[SKILL].replace("x = 1","x = 1 # type: str"))),
 ("front matter","full",text(SKILL,BLOB[SKILL].replace("name: pp-ph","name: other"))),
 ("unbalanced fence","full",text(DOC,BLOB[DOC]+FENCE+"python\nx = 2\n")),
 ("unbalanced Org block","full",text(ORG,BLOB[ORG]+"#+BEGIN_SRC python\nx = 2\n")),
 ("snippet block body","full",text(DOC, BLOB[DOC]+"--8<--\nexample_b.txt\n--8<--\n")),
 ("indented Markdown body","full",text(DOC,BLOB[DOC]+"\n    result = 2\n")),
 ("quoted indented code","full",text(DOC,BLOB[DOC]+"\n>     result = 2\n")),
 ("Org Babel property","full",text(ORG,BLOB[ORG]+"\n:PROPERTIES:\n:header-args: :results value\n:END:\n")),
 ("active HTML","full",text(DOC,BLOB[DOC]+"<style>x{color:red}</style>\n")),
 ("control byte","full",text(DOC,b"plain\x00text")),
 ("empty tree mutation","full",lambda root:None),
]

for label, expected, mutation in cases:
    with tempfile.TemporaryDirectory(prefix="docs-fast-lane-") as t:
        root=Path(t)
        git(root,"init","-q")
        for name,value in BLOB.items(): setfile(root,name,value)
        if label=="skill encoding cookie":
            setfile(root,SKILL,BLOB[SKILL].replace(FENCE+"python\n",FENCE+"python\n# -*- coding: utf-8 -*-\n").replace("x = 1","x = 'é'"))
        elif label=="snippet block body":
            setfile(root,DOC,BLOB[DOC]+"--8<--\nexample_a.txt\n--8<--\n")
        elif label=="indented Markdown body":
            setfile(root,DOC,BLOB[DOC]+"\n    result = 1\n")
        elif label=="quoted indented code":
            setfile(root,DOC,BLOB[DOC]+"\n>     result = 1\n")
        elif label=="Org Babel property":
            setfile(root,ORG,BLOB[ORG]+"\n:PROPERTIES:\n:header-args: :results silent\n:END:\n")
        git(root,"add","--all")
        git(root,"commit","-q","-m","base")
        base=git(root,"rev-parse","HEAD")
        mutation(root)
        git(root,"add","--all")
        git(root,"commit","-q","--allow-empty","-m","head")
        head=git(root,"rev-parse","HEAD")
        tree=git(root,"rev-parse","HEAD^{tree}")
        merge=git(root,"commit-tree",tree,"-p",base,"-p",head,"-m","merge")
        git(root,"checkout","--quiet","--detach",merge)
        receipt=gate.classify(root,merge,base,head)
        assert receipt["mode"]==expected,(label,receipt)
        if label=="guide prose":
            for broken_args in ((merge,head,base),(merge,base,"f"*40),("f"*40,base,head)):
                try:
                    gate.classify(root,*broken_args)
                except ValueError:
                    pass
                else:
                    raise AssertionError("wrong event pin accepted")
            setfile(root,DOC,"local dirty")
            assert gate.main([str(root),merge,base,head])==2
print(json.dumps({"classified_git_fixtures":len(cases),"positive":4,
                  "full_fallbacks":len(cases)-4,
                  "invalid_checkout_controls":4,"no_candidate_code_executed":True},indent=2))
