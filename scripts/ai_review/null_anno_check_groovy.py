#!/usr/bin/env python3
"""
Check that Groovy subclasses repeat the nullability annotations (@NotNull / @NonNull / @Nullable)
declared on the parent Java interface/class they extend or implement.

The parent contracts are produced by scripts/ai_review/NullAnnoCheck.java --dump-contracts.

Usage:
    java scripts/ai_review/NullAnnoCheck.java --dump-contracts src/main/java > contracts.txt
    python3 scripts/ai_review/null_anno_check_groovy.py contracts.txt <groovy-root> [<groovy-root> ...]
"""

import re
import sys
from pathlib import Path

NON_NULL = {"NotNull", "NonNull"}
NULLABLE = {"Nullable"}

# class Foo extends Bar / class Foo implements Bar, Baz
CLASS_RE = re.compile(
    r"^\s*(?:(?:public|private|protected|static|abstract|final)\s+)*"
    r"class\s+(?P<name>\w+)\s*(?:<[^>]*>)?\s*"
    r"(?:extends\s+(?P<ext>[\w.$]+)|implements\s+(?P<impl>[^{]+?))?\s*\{",
    re.MULTILINE,
)

# method declaration: optional modifiers, return type, name, ( params )
METHOD_RE = re.compile(
    r"^(?P<indent>[ \t]*)"
    r"(?P<preAnnos>(?:@\w+(?:\.\w+)*[ \t]+)*)"
    r"(?P<mods>(?:(?:public|private|protected|static|final|synchronized|native|abstract|default)[ \t]+)*)"
    r"(?P<ret>[A-Za-z_$][\w.$<>\[\],?\s]*?)\s+"
    r"(?P<name>\w+)\s*\((?P<params>[^)]*)\)\s*(?:throws\s+[\w.,\s]+?)?\{",
    re.MULTILINE,
)

STANDALONE_ANNO_RE = re.compile(r"^@\w+(?:\.\w+)*$")

PARAM_RE = re.compile(
    r"(?P<annos>(?:@\w+(?:\.\w+)*\s+)*)"
    r"(?P<type>[A-Za-z_$][\w.$]*(?:\s*<[^<>]*>)?(?:\s*\[\s*\])*)"
    r"\s+(?P<name>\w+)")


def strip_comments_and_strings(text):
    """Replace comments and string literals with spaces, preserving offsets and line structure."""
    out = []
    i = 0
    n = len(text)

    def blank(chunk):
        return ''.join('\n' if ch == '\n' else ' ' for ch in chunk)

    while i < n:
        c = text[i]
        if c == '/' and i + 1 < n and text[i + 1] == '/':
            start = i
            while i < n and text[i] != '\n':
                i += 1
            out.append(blank(text[start:i]))
            continue
        if c == '/' and i + 1 < n and text[i + 1] == '*':
            start = i
            i += 2
            while i + 1 < n and not (text[i] == '*' and text[i + 1] == '/'):
                i += 1
            i = min(i + 2, n)
            out.append(blank(text[start:i]))
            continue
        if c in '"\'':
            quote = c
            start = i
            triple = text[i:i + 3] == quote * 3
            if triple:
                i += 3
                while i < n and text[i:i + 3] != quote * 3:
                    i += 1
                i = min(i + 3, n)
            else:
                i += 1
                while i < n and text[i] != quote:
                    if text[i] == '\\':
                        i += 1
                    i += 1
                i = min(i + 1, n)
            out.append(blank(text[start:i]))
            continue
        out.append(c)
        i += 1
    return ''.join(out)


def standalone_annos_above(lines, idx):
    """Collect annotations from standalone annotation lines directly above the given 0-based line index."""
    annos = set()
    k = idx
    while k >= 0:
        s = lines[k].strip()
        if s == '':
            k -= 1
            continue
        if STANDALONE_ANNO_RE.match(s):
            annos.update(re.findall(r"@(\w+)", s))
            k -= 1
            continue
        break
    return annos


def erase_generics(text):
    return re.sub(r"<[^>]*>", "", text)


def matching_brace(text, open_index):
    depth = 0
    i = open_index
    while i < len(text):
        if text[i] == '{':
            depth += 1
        elif text[i] == '}':
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return -1


def load_contracts(path):
    """owner|name|paramTypes|retAnnos|paramAnnos"""
    contracts = {}
    for line in Path(path).read_text().splitlines():
        if not line.strip() or line.startswith('skip missing'):
            continue
        parts = line.split('|')
        if len(parts) < 5:
            continue
        owner, name, ptypes, ret, params = parts[0], parts[1], parts[2], parts[3], parts[4]
        ret_annos = {a for a in ret.split(';') if a}
        param_annos = []
        if params:
            for p in params.split(','):
                param_annos.append({a for a in p.split(';') if a})
        contracts.setdefault(owner, []).append({
            'name': name,
            'param_types': [t for t in ptypes.split(',') if t],
            'ret_annos': ret_annos,
            'param_annos': param_annos,
        })
    return contracts


def resolve_parent(raw, file_owners):
    """Map a raw parent type name to a known contract owner."""
    raw = raw.strip()
    if raw in file_owners:
        return raw
    tail = raw.split('.')[-1]
    cands = [o for o in file_owners if o.split('.')[-1] == tail]
    if len(cands) == 1:
        return cands[0]
    return None


def main():
    if len(sys.argv) < 3:
        print(__doc__)
        return 2
    contracts = load_contracts(sys.argv[1])
    roots = sys.argv[2:]

    violations = []
    checked = 0

    for root in roots:
        for path in sorted(Path(root).rglob('*.groovy')):
            raw_text = path.read_text(encoding='utf-8', errors='replace')
            raw_lines = raw_text.split('\n')
            text = strip_comments_and_strings(raw_text)
            for m in CLASS_RE.finditer(text):
                name = m.group('name')
                parents = []
                if m.group('ext'):
                    parents.append(m.group('ext'))
                if m.group('impl'):
                    for p in m.group('impl').split(','):
                        parents.append(p)
                resolved = []
                for p in parents:
                    owner = resolve_parent(p, contracts)
                    if owner:
                        resolved.append(owner)
                if not resolved:
                    continue

                body_start = m.end() - 1
                body_end = matching_brace(text, body_start)
                if body_end < 0:
                    continue
                body = text[body_start + 1:body_end]

                methods = {}
                for mm in METHOD_RE.finditer(body):
                    methods.setdefault(mm.group('name'), []).append(mm)

                for owner in resolved:
                    for contract in contracts[owner]:
                        cands = methods.get(contract['name'])
                        if not cands:
                            continue
                        for mm in cands:
                            params = [p for p in PARAM_RE.finditer(mm.group('params'))
                                      if p.group('name') not in ('return',)]
                            if len(params) != len(contract['param_types']):
                                continue
                            # type check (simple name compare, generics stripped)
                            ok = True
                            for p, expected in zip(params, contract['param_types']):
                                actual = erase_generics(p.group('type')).split('.')[-1]
                                exp = erase_generics(expected).split('.')[-1]
                                if actual != exp:
                                    ok = False
                                    break
                            if not ok:
                                continue
                            checked += 1
                            method_line = raw_text[:body_start + 1 + mm.start()].count('\n') + 1

                            # return value: annotations on the declaration line plus any
                            # standalone annotation lines directly above the declaration
                            ret_annos = {a for a in re.findall(r"@(\w+)", mm.group('preAnnos'))}
                            ret_annos |= {a for a in re.findall(r"@(\w+)", mm.group('ret'))}
                            ret_annos |= standalone_annos_above(raw_lines, method_line - 2)
                            child_ret = ret_annos & (NON_NULL | NULLABLE)
                            parent_ret = contract['ret_annos'] & (NON_NULL | NULLABLE)
                            if parent_ret & NON_NULL and not (child_ret & NON_NULL):
                                violations.append(
                                    f"{path}:{method_line}: {name} :: {mm.group('name')}"
                                    f" -- return value is {sorted(parent_ret & NON_NULL)} in {owner}"
                                    f" but the override declares no nullability annotation")
                            elif parent_ret & NULLABLE and (child_ret & NON_NULL):
                                violations.append(
                                    f"{path}:{method_line}: {name} :: {mm.group('name')}"
                                    f" -- return value is {sorted(parent_ret & NULLABLE)} in {owner}"
                                    f" but the override declares {sorted(child_ret & NON_NULL)}")

                            # parameters
                            for idx, (p, expected) in enumerate(zip(params, contract['param_types'])):
                                p_annos = {a for a in re.findall(r"@(\w+)", p.group('annos'))}
                                parent_p = contract['param_annos'][idx] & (NON_NULL | NULLABLE)
                                if parent_p & NON_NULL and not (p_annos & NON_NULL):
                                    violations.append(
                                        f"{path}:{method_line}: {name} :: {mm.group('name')}"
                                        f" -- parameter #{idx + 1} ({expected}) is"
                                        f" {sorted(parent_p & NON_NULL)} in {owner}"
                                        f" but the override declares no nullability annotation")
                                elif parent_p & NULLABLE and (p_annos & NON_NULL):
                                    violations.append(
                                        f"{path}:{method_line}: {name} :: {mm.group('name')}"
                                        f" -- parameter #{idx + 1} ({expected}) is"
                                        f" {sorted(parent_p & NULLABLE)} in {owner}"
                                        f" but the override declares {sorted(p_annos & NON_NULL)}")

    for v in violations:
        print(v)
    print()
    print(f"Checked {checked} Groovy override pair(s); {len(violations)} violation(s)")
    return 1 if violations else 0


if __name__ == '__main__':
    sys.exit(main())
