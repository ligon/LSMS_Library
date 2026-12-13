"""Choose the validation route from trusted immutable base code."""
import importlib.util
import json
from pathlib import Path
import re
import subprocess
import sys

# Initial allowlist is finite. Do not infer safety from the .md/.org suffix.
PP_PH_SKILL = ".claude/skills/add-feature/pp-ph/SKILL.md"
PP_PH_COMMENT = {
    "# Concatenate and drop people who left between rounds",
    "# Concatenate visits and drop rows with no selected payload",
}
MARKDOWN = {
    PP_PH_SKILL,
    "docs/guide/feature.md",
    "lsms_library/countries/Tanzania/_/449_OFFICIAL_BRIDGE.md",
}
ORG = {
    f"lsms_library/countries/{name}/_/CONTENTS.org"
    for name in ("Burkina_Faso","Ethiopia","Malawi","Mali","Niger","Nigeria","Tanzania","Uganda")
}
SHA = re.compile(r"[0-9a-f]{40}")
RAW = re.compile(rb":([0-7]{6}) ([0-7]{6}) ([0-9a-f]{40}) ([0-9a-f]{40}) ([A-Z])")
ORG_BLOCK = re.compile(r"^\s*#\+(begin|end)_([a-z0-9_-]+)\b", re.I)
ORG_DIRECTIVE = re.compile(r"^\s*#\+|(?:^|[^a-z_])(?:src|call)_[a-z0-9_-]+(?:\[[^\]]*\])?[\[{(]", re.I)
ORG_PROPERTY = re.compile(r"^\s*:(?:header-args(?::[a-z0-9_-]+)?\+?|var|properties|end)\s*:",re.I)
SNIPPET_DELIMITER = re.compile(r"^\s*(?:>\s*)*--8<--\s*$")
ACTIVE_HTML = re.compile(r"<\s*/?\s*(?:script|style|iframe|object|embed|link|meta|base)\b",re.I)
INDENTED_MD = re.compile(r"^(?:[ \t]*>[ \t]?)*(?: {4}|\t)")
FENCE = re.compile(r"^\s*(?:(?:>\s*)*)([\x60~]{3,})(.*)$")
SENSITIVE_MD = re.compile(
    r"^\s*:::|\{%\s*(?:include|import|raw|exec)|^\s*--8<--|<\s*(?:script|iframe|object|embed)\b",
    re.I,
)
MAX_FILE_BYTES = 2_000_000
MAX_CHANGED = len(ORG | MARKDOWN)


class Uncertain(Exception):
    pass


def git(repo, *args):
    return subprocess.run(
        ["/usr/bin/git", "--no-optional-locks", "--no-replace-objects", "-c", "core.fsmonitor=false",
         "-C", str(repo), *args],
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
        check=True, timeout=10,
        env={"PATH":"/usr/bin:/bin", "LANG":"C", "GIT_CONFIG_NOSYSTEM":"1",
             "GIT_CONFIG_GLOBAL":"/dev/null", "GIT_OPTIONAL_LOCKS":"0"},
    ).stdout


def read_guard():
    p = Path(__file__).resolve().with_name("pr_data_checkout.py")
    spec = importlib.util.spec_from_file_location("_trusted_checkout_verifier", p)
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m.verify_checkout


def changes(raw):
    if not raw:
        return []
    items = raw.split(b"\0")
    if items.pop() != b"" or len(items)%2 or len(items)//2>MAX_CHANGED:
        raise Uncertain
    pairs = []
    for raw_meta, raw_name in zip(items[0::2],items[1::2]):
        match = RAW.fullmatch(raw_meta)
        if match is None:
            raise Uncertain
        try:
            path = raw_name.decode("ascii")
        except UnicodeDecodeError:
            raise Uncertain from None
        prior_mode, next_mode, old, new, status = match.groups()
        if prior_mode != b"100644" or next_mode != b"100644" or status != b"M":
            raise Uncertain
        if path not in ORG|MARKDOWN:
            raise Uncertain
        pairs.append((path,old.decode("ascii"),new.decode("ascii")))
    if len({x[0] for x in pairs})!=len(pairs):
        raise Uncertain
    return pairs


def text_blob(repo, oid):
    size = int(git(repo,"cat-file","-s",oid))
    if size > MAX_FILE_BYTES:
        raise Uncertain
    data = git(repo,"cat-file","blob",oid)
    if len(data)!=size or any(c<32 and c not in (9,10,13) for c in data):
        raise Uncertain
    try:
        return data.decode("utf-8",errors="strict")
    except UnicodeDecodeError:
        raise Uncertain from None


def org_projection(text):
    """Protect marked blocks, directives and drawers except plain link IDs."""
    out, stack = [], []
    lines = text.splitlines()
    i = 0
    while i < len(lines):
        line = lines[i]
        marker = ORG_BLOCK.match(line)
        if not stack and line.strip().lower() == ":properties:":
            end = next((n for n in range(i+1,len(lines)) if lines[n].strip().lower()==":end:"),None)
            if end is None:
                raise Uncertain
            interior = lines[i+1:end]
            link_only = (i>0 and re.match(r"^\*+[ \t]+\S", lines[i-1])
                         and len(interior)==1
                         and re.fullmatch(r"[ \t]*:CUSTOM_ID:[ \t]+[A-Za-z0-9_-]+[ \t]*",interior[0]))
            if not link_only:
                out.extend(lines[i:end+1])
            i = end + 1
            continue
        if marker:
            mark, role = (x.lower() for x in marker.groups())
            if mark=="begin":
                stack.append(role)
            elif not stack or stack.pop()!=role:
                raise Uncertain
            out.append(line)
        elif stack or ORG_DIRECTIVE.search(line) or ORG_PROPERTY.match(line):
            out.append(line)
        i += 1
    if stack:
        raise Uncertain
    return out


def markdown_projection(text, *, skill_comments=False):
    """Retain front matter, fenced examples, and import/embed directives."""
    if ACTIVE_HTML.search(text):
        raise Uncertain
    lines=text.splitlines()
    out=[]
    if lines and lines[0].strip()=="---":
        try:
            i=next(n for n,line in enumerate(lines[1:],1) if line.strip() in {"---","..."})
        except StopIteration:
            raise Uncertain from None
        out.extend(lines[:i+1])
        lines=lines[i+1:]
    opened=None
    block=[]
    snippets=False
    for line in lines:
        m=FENCE.match(line)
        if opened is not None:
            if m and m[1][0]==opened[0][0] and len(m[1])>=len(opened[0]) and not m[2].strip():
                # This one exact comment pair was reviewed on #1888.
                # All other fenced bytes, including encoding cookies, remain protected.
                if skill_comments and opened[1]=="python":
                    project=[None if body in PP_PH_COMMENT else body for body in block]
                else:
                    project=block
                out.append(("code",project))
                out.append(line)
                opened=None
            else:
                block.append(line)
        elif snippets:
            out.append(line)
            if SNIPPET_DELIMITER.match(line):
                snippets=False
        elif SNIPPET_DELIMITER.match(line):
            out.append(line)
            snippets=True
        elif m:
            if len(set(m[1]))!=1:
                raise Uncertain
            opened=m[1],m[2].strip()
            block=[]
            out.append(line)
        elif SENSITIVE_MD.search(line) or "--8<--" in line or INDENTED_MD.match(line):
            out.append(line)
    if opened is not None or snippets:
        raise Uncertain
    return out


def classify(repo, merge, base, head):
    if any(not isinstance(x,str) or not SHA.fullmatch(x) for x in (merge,base,head)):
        raise ValueError("invalid-event")
    actual=git(repo,"rev-parse","HEAD").decode("ascii").strip()
    parents=git(repo,"show","-s","--format=%P","HEAD").decode("ascii").split()
    proof=read_guard()(actual,parents,merge,base,head)
    # Refuse checkout inconsistencies, not merely dispatch full to another SHA.
    if git(repo,"status","--porcelain","--untracked-files=all"):
        raise ValueError("dirty-checkout")
    try:
        raw=git(repo,"diff-tree","--no-commit-id","--no-renames","--no-ext-diff",
                "--ignore-submodules=none","--no-abbrev","-r","--raw","-z",base,merge)
        entries=changes(raw)
        if not entries:
            mode, reason = "full", "empty-change-set"
        else:
            for path, old, new in entries:
                prev, curr = (text_blob(repo, oid) for oid in (old,new))
                if path in ORG:
                    same = org_projection(prev)==org_projection(curr)
                else:
                    md = {"skill_comments":path==PP_PH_SKILL}
                    same = markdown_projection(prev,**md)==markdown_projection(curr,**md)
                if not same:
                    raise Uncertain
            mode, reason = "docs", "reviewed-narrative-edits"
    except (Uncertain,OSError,ValueError,subprocess.SubprocessError):
        mode, reason = "full", "uncertain-change-set"
    return {"mode":mode,"reason":reason,"tested_source":proof}


def main(argv):
    try:
        if len(argv)!=4:
            raise ValueError("arguments")
        record=classify(Path(argv[0]),*argv[1:])
    except (OSError,ValueError,subprocess.SubprocessError):
        print(json.dumps({"mode":"refused","reason":"unverified-checkout"}))
        return 2
    print(json.dumps(record,sort_keys=True))
    return 0


if __name__=="__main__":
    sys.exit(main(sys.argv[1:]))
