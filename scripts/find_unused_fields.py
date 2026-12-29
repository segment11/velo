#!/usr/bin/env python3
"""
Find Java fields (class properties) that are no longer used in the production path.

Why this exists:
    The repo already removes unused *config* properties (see commit "refactor(conf): remove
    unused conf properties"), but class fields rot the same way: a refactor leaves a field
    that is only assigned in a constructor, or only read by a test, or not read at all. This
    script makes that audit mechanical over the whole main source tree.

Two independent passes, both reported:

  1. Source word scan (always on)
     Every field declaration is located with a brace tracker that knows whether a block is a
     *type body* or a *code block*, so locals and parameters are never reported. The field
     name is then counted over the whole repo (production sources, test sources, scripts and
     configs). This pass is conservative - a name that collides with a common word looks
     "used" - but it also catches the accesses a bytecode scan cannot see (reflection,
     Groovy property access by name, scripts).

  2. Bytecode scan (--bytecode)
     `scripts/field_usage_bytecode.py` resolves the real read/write counts from the compiled
     classes. This pass is exact for compiled code and is what separates "only used by tests"
     from "used in production".

Usage:
    python3 scripts/find_unused_fields.py                       # source word scan
    python3 scripts/find_unused_fields.py --submodules          # include segment_common/segmentweb
    python3 scripts/find_unused_fields.py --list FIELD_NAME     # show every reference of a field
    python3 scripts/find_unused_fields.py --include-public      # also report non-private fields
    python3 scripts/find_unused_fields.py --write-only          # also report fields only written
    python3 scripts/find_unused_fields.py --all                 # include fields with prod refs

Bytecode mode:
    ./gradlew compileJava compileGroovy compileTestJava compileTestGroovy
    python3 scripts/field_usage_bytecode.py --json /tmp/main.json \
        --classes build/classes/java/main --classes build/classes/groovy/main
    python3 scripts/field_usage_bytecode.py --json /tmp/test.json \
        --classes build/classes/java/test --classes build/classes/groovy/test
    python3 scripts/find_unused_fields.py --bytecode /tmp/main.json --test-bytecode /tmp/test.json

Known limitations - always read the code of a hit before deleting:
    - the source pass counts identifiers, not symbols: a local variable, a method or a field
      of another class with the same name counts as a "ref", so results are conservative
      (a real hit needs a manual read to confirm)
    - reflection (Field.get / set by name) is invisible to the bytecode pass; the source pass
      catches it, so always cross check a hit with --list NAME
    - Groovy classes are not parsed as declarations, only Java sources are
"""

import argparse
import json
import os
import re
import sys
from collections import defaultdict

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

MAIN_DIRS = ["src/main/java", "src/main/groovy", "dyn/src"]
TEST_DIRS = ["src/test/groovy", "src/test/java", "dyn/test"]
SUBMODULE_MAIN_DIRS = ["segment_common/src", "segmentweb/src"]
SUBMODULE_TEST_DIRS = ["segment_common/test", "segmentweb/test"]

SKIP_DIRS = {"bin", "build", ".git", ".gradle", "out", ".codegraph", ".context", "node_modules"}
SRC_EXT = (".java", ".groovy")
OTHER_EXCLUDE_EXT = (".html", ".md", ".log", ".class", ".jar", ".png", ".jpg", ".csv")
OTHER_MAX_BYTES = 1_000_000

TRIPLE_STRING = re.compile(r"'''.*?'''|\"\"\".*?\"\"\"", re.DOTALL)
BLOCK_COMMENT = re.compile(r"/\*.*?\*/", re.DOTALL)
LINE_COMMENT = re.compile(r"(^|[^:])//[^\n]*", re.MULTILINE)
STRING = re.compile(r"'(?:\\.|[^'\\\n])*'|\"(?:\\.|[^\"\\\n])*\"", re.DOTALL)

WORD = re.compile(r"[A-Za-z_$][\w$]*")
IDENT = re.compile(r"^[A-Za-z_$][\w$]*$")

# a statement that declares one or more fields
FIELD_STMT = re.compile(
    r"^(?P<ann>(?:@\w+(?:\([^)]*\))?\s*)*)"
    r"(?P<mods>(?:(?:public|protected|private|static|final|transient|volatile)\s+)*)"
    r"(?P<type>[A-Za-z_$][\w$.]*\s*(?:<[^;=]*>)?(?:\s*\[\s*\])*)\s+"
    r"(?P<names>[A-Za-z_$][\w$]*(?:\s*,\s*[A-Za-z_$][\w$]*)*)\s*(?P<tail>=[^;]*)?;$",
    re.DOTALL,
)

TYPE_DECL = re.compile(r"\b(?:class|interface|enum|record|@interface)\s+([A-Za-z_$][\w$]*)")

# words that look like a type in a statement but are control keywords - a field declaration
# never starts with one of them
STATEMENT_KEYWORDS = {
    "return", "throw", "new", "case", "default", "do", "else", "break", "continue",
    "assert", "yield", "this", "super", "instanceof", "synchronized", "try", "catch",
    "finally", "switch", "if", "while", "for", "var",
}

PRIVATE_MODS = {"private", "protected", "public"}

# a compile time constant initializer: javac inlines the value at every use site, so the
# field never shows up in the bytecode and the bytecode pass cannot judge it
CONST_INITIALIZER = re.compile(
    r"^(?:"
    r"[-+]?\d[\d_]*(?:\.\d[\d_]*)?(?:[lLfFdD])?"      # number
    r"|0[xXbB][0-9a-fA-F_]+(?:[lL])?"                 # hex / binary
    r"|'(?:\\.|[^'\\])'"                              # char
    r"|\"(?:\\.|[^\"\\])*\""                         # string
    r"|true|false|null"
    r")$"
)


def strip_comments_and_strings(text: str) -> str:
    text = TRIPLE_STRING.sub(" ", text)
    text = BLOCK_COMMENT.sub(" ", text)
    text = LINE_COMMENT.sub(r"\1 ", text)
    text = STRING.sub(" ", text)
    return text


def walk(base: str, exts) -> list:
    out = []
    for dirpath, dirnames, filenames in os.walk(base):
        dirnames[:] = [d for d in dirnames if d not in SKIP_DIRS]
        for fn in filenames:
            if fn.endswith(exts):
                out.append(os.path.join(dirpath, fn))
    return out


def read(path: str) -> str:
    with open(path, "r", encoding="utf-8", errors="replace") as f:
        return f.read()


def find_fields(path: str, code: str, package: str):
    """Return list of field dicts declared in one java file.

    Each entry: {"class": fqn, "name": str, "mods": tuple, "start": int, "end": int}
    """
    fields = []
    stack = []          # True = type body, False = code block
    type_names = []    # simple name of the type owning each open block
    type_kinds = []    # 'interface' for interface blocks, 'class' otherwise
    stmt_start = 0
    i = 0
    n = len(code)
    while i < n:
        c = code[i]
        if c == "{":
            head = code[stmt_start:i]
            m = TYPE_DECL.search(head)
            if m:
                stack.append(True)
                type_names.append(m.group(1))
                type_kinds.append("interface" if re.search(r"\binterface\b", head) else "class")
            else:
                stack.append(False)
                type_names.append(None)
                type_kinds.append(None)
            stmt_start = i + 1
        elif c == "}":
            if stack:
                stack.pop()
                type_names.pop()
                type_kinds.pop()
            stmt_start = i + 1
        elif c == ";":
            stmt = code[stmt_start:i + 1]
            # a field lives directly in a type body: every enclosing block is a type body
            if stack and all(stack):
                m = FIELD_STMT.match(stmt.strip())
                if m and m.group("type").split()[0] not in STATEMENT_KEYWORDS:
                    mods = (m.group("mods") or "").split()
                    owners = [t for t in type_names if t]
                    # bytecode names nested types with '$': io.velo.Outer$Inner
                    if owners:
                        fqn = (package + "." + "$".join(owners)) if package else "$".join(owners)
                    else:
                        fqn = package
                    for nm in m.group("names").split(","):
                        nm = nm.strip()
                        if IDENT.match(nm):
                            init = (m.group("tail") or "").strip()
                            if init.startswith("="):
                                init = init[1:].strip()
                            mods = list(mods)
                            # interface fields are implicitly public static final
                            if type_kinds and type_kinds[-1] == "interface":
                                for implicit in ("public", "static", "final"):
                                    if implicit not in mods:
                                        mods.append(implicit)
                            fields.append({
                                "class": fqn,
                                "name": nm,
                                "mods": tuple(mods),
                                "init": init,
                                "start": stmt_start,
                                "end": i,
                            })
            stmt_start = i + 1
        i += 1
    return fields


def build_word_index(files, strict: bool):
    index = defaultdict(set)
    for f in files:
        text = read(f)
        if strict:
            text = strip_comments_and_strings(text)
        for w in set(WORD.findall(text)):
            index[w].add(f)
    return index


def load_json(path):
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Find Java fields that are no longer used in the production path",
    )
    parser.add_argument("--submodules", action="store_true",
                        help="include segment_common/segmentweb source sets")
    parser.add_argument("--list", metavar="NAME", dest="list_name",
                        help="list every file mentioning the field NAME")
    parser.add_argument("--include-public", action="store_true",
                        help="also report public/protected/package fields (default: private only)")
    parser.add_argument("--write-only", action="store_true",
                        help="also report fields that production code only writes, never reads")
    parser.add_argument("--all", action="store_true",
                        help="also print the fields that are still used in production code")
    parser.add_argument("--bytecode", metavar="JSON",
                        help="field usage map of the main classes (scripts/field_usage_bytecode.py)")
    parser.add_argument("--test-bytecode", metavar="JSON",
                        help="field usage map of the test classes")
    args = parser.parse_args()

    main_dirs = list(MAIN_DIRS) + (SUBMODULE_MAIN_DIRS if args.submodules else [])
    test_dirs = list(TEST_DIRS) + (SUBMODULE_TEST_DIRS if args.submodules else [])

    main_files, test_files = [], []
    for d in main_dirs:
        p = os.path.join(ROOT, d)
        if os.path.isdir(p):
            main_files += walk(p, SRC_EXT)
    for d in test_dirs:
        p = os.path.join(ROOT, d)
        if os.path.isdir(p):
            test_files += walk(p, SRC_EXT)
    if not main_files:
        print(f"no main sources found under {ROOT} - run from the repo root", file=sys.stderr)
        return 1

    java_files = [f for f in main_files if f.endswith(".java")]
    main_index = build_word_index(main_files, strict=True)
    test_index = build_word_index(test_files, strict=True)

    other_files = []
    for dirpath, dirnames, filenames in os.walk(ROOT):
        dirnames[:] = [d for d in dirnames if d not in SKIP_DIRS]
        for fn in filenames:
            if fn.endswith(SRC_EXT) or fn.endswith(OTHER_EXCLUDE_EXT):
                continue
            p = os.path.join(dirpath, fn)
            try:
                if os.path.getsize(p) > OTHER_MAX_BYTES:
                    continue
                if WORD.search(read(p)):
                    other_files.append(p)
            except (OSError, UnicodeDecodeError):
                continue
    other_index = build_word_index(other_files, strict=False)
    other_index = {w: {f for f in fs if not f.endswith("find_unused_fields.py")}
                   for w, fs in other_index.items()}

    if args.list_name:
        name = args.list_name
        print(f"=== refs for field '{name}' ===")
        for label, idx in (("production", main_index), ("test", test_index),
                           ("scripts/configs", other_index)):
            refs = idx.get(name, set())
            print(f"  {label}: {len(refs)}")
            for f in sorted(refs)[:20]:
                print(f"      {os.path.relpath(f, ROOT)}")
        return 0

    # collect all fields of all java main files
    all_fields = []
    for f in java_files:
        raw = read(f)
        pkg_m = re.search(r"^\s*package\s+([\w.]+)", raw, re.MULTILINE)
        pkg = pkg_m.group(1) if pkg_m else ""
        code = strip_comments_and_strings(raw)
        for fld in find_fields(f, code, pkg):
            fld["file"] = f
            all_fields.append(fld)

    def own_refs(fld):
        """Identifier occurrences of the field name inside its own file (excluding the decl)."""
        code = strip_comments_and_strings(read(fld["file"]))
        own = code[:fld["start"]] + " " + code[fld["end"] + 1:]
        return len(re.findall(r"\b" + re.escape(fld["name"]) + r"\b", own))

    def prod_refs(fld):
        """Production files referencing the field name, including its own file."""
        refs = {f for f in main_index.get(fld["name"], set()) if f != fld["file"]}
        if own_refs(fld):
            refs.add(fld["file"])
        return refs

    def write_only(fld):
        """True when the field name only shows up in an assignment position."""
        for f in {fld["file"]} | prod_refs(fld):
            code = strip_comments_and_strings(read(f))
            for m in re.finditer(r"\b" + re.escape(fld["name"]) + r"\b", code):
                before = code[max(0, m.start() - 12):m.start()]
                after = code[m.end():m.end() + 3]
                if re.search(r"(?:\.|this\.)\s*$", before):
                    before_strip = before.split(".")[-1].strip()
                else:
                    before_strip = before
                if re.search(r"(?:=|<\+=|\+=|-=|\*=|/=|&=|\|=|\^=|<<=|>>=|\+\+|--)\s*$", before_strip):
                    continue  # a write
                if re.match(r"\s*\+\+|--", after):
                    continue  # a write
                return False
        return True

    unused = []
    used = []
    for fld in all_fields:
        mods = set(fld["mods"])
        is_private = "private" in mods or not (mods & PRIVATE_MODS)
        if not args.include_public and not is_private:
            continue
        if prod_refs(fld):
            if args.write_only and write_only(fld):
                unused.append((fld, "WRITE_ONLY"))
            else:
                used.append(fld)
        else:
            unused.append((fld, "TEST_ONLY" if test_index.get(fld["name"]) else "DEAD"))

    def rel(p):
        return os.path.relpath(p, ROOT)

    def print_fields(title, entries):
        if not entries:
            print(f"{title}\n  (none)\n")
            return
        print(title)
        for fld, kind in entries:
            trefs = sorted(test_index.get(fld["name"], set()))
            orefs = sorted(other_index.get(fld["name"], set()))
            mods = " ".join(fld["mods"]) or "package-private"
            line = (f"  {kind}  {fld['class']}.{fld['name']}  ({mods})  "
                    f"[{rel(fld['file'])}]  prod={len(prod_refs(fld))} tests={len(trefs)}")
            if orefs:
                line += f" other={len(orefs)}"
            print(line)
            for t in trefs[:4]:
                print(f"      test : {rel(t)}")
            if len(trefs) > 4:
                print(f"      ... +{len(trefs) - 4} more test files")
            for o in orefs[:4]:
                print(f"      other: {rel(o)}")
        print()

    # ---- bytecode pass -------------------------------------------------------
    if args.bytecode:
        main_map = load_json(args.bytecode)
        test_map = load_json(args.test_bytecode) if args.test_bytecode else {}

        def bc_key(fld):
            return f"{fld['class']}.{fld['name']}"

        def inlined_constant(fld):
            """True when javac folds the field value into every use site, so the bytecode
            cannot judge it. javac inlines `static final` constant variables (including the
            implicit ones in interfaces) and also folds reads of a `final` instance field
            initialized with a constant expression inside its own class."""
            mods = set(fld["mods"])
            if "final" not in mods:
                return False
            init = fld.get("init", "")
            if not init:
                return True  # interface constant
            if CONST_INITIALIZER.match(init):
                return True
            # a constant expression: literals, identifiers and operators only
            if re.search(r"\bnew\b|\{", init):
                return False
            if re.search(r"[A-Za-z_$][\w$]*\s*\(", init):
                return False  # a method call is not a constant expression
            stripped = re.sub(r"\"(?:\\.|[^\"\\])*\"", "", init)
            stripped = re.sub(r"'(?:\\.|[^'\\])*'", "", stripped)
            stripped = re.sub(r"[A-Za-z_$][\w$]*", "", stripped)
            stripped = re.sub(r"[0-9._]+", "", stripped)
            return not re.search(r"[A-Za-z_$]", stripped)

        bc_rows = []
        skipped_constants = 0
        for fld in all_fields:
            if inlined_constant(fld):
                skipped_constants += 1
                continue
            key = bc_key(fld)
            m = main_map.get(key, {"reads": 0, "writes": 0, "users": []})
            t = test_map.get(key, {"reads": 0, "writes": 0, "users": []})
            if m["reads"] == 0 and m["writes"] == 0:
                kind = "DEAD" if (t["reads"] == 0 and t["writes"] == 0) else "TEST_ONLY"
            elif m["reads"] == 0:
                kind = "WRITE_ONLY" if t["reads"] == 0 else "WRITE_ONLY+TEST_READ"
            else:
                continue
            bc_rows.append((fld, kind, m, t))

        print("=== BYTECODE PASS (exact read/write counts from the compiled classes) ===")
        print(f"  skipped {skipped_constants} compile time constants (javac inlines them)")
        for fld, kind, m, t in bc_rows:
            mods = " ".join(fld["mods"]) or "package-private"
            print(f"  {kind}  {fld['class']}.{fld['name']}  ({mods})  [{rel(fld['file'])}]")
            print(f"      prod: reads={m['reads']} writes={m['writes']}   "
                  f"test: reads={t['reads']} writes={t['writes']}")
            if t["users"]:
                print(f"      test users: {', '.join(t['users'][:4])}")
            name_refs = sorted(test_index.get(fld["name"], set()))
            if name_refs:
                print(f"      name in sources: {', '.join(rel(x) for x in name_refs[:4])}")
            orefs = sorted(other_index.get(fld["name"], set()))
            if orefs:
                print(f"      name in other files: {', '.join(rel(x) for x in orefs[:4])}")
        print(f"  -> {len(bc_rows)} candidates")
        print()

    test_only = [e for e in unused if e[1] == "TEST_ONLY"]
    dead = [e for e in unused if e[1] == "DEAD"]
    wonly = [e for e in unused if e[1] == "WRITE_ONLY"]

    print(f"java main files: {len(java_files)}  fields scanned: {len(all_fields)}  "
          f"private-only={not args.include_public}")
    print()
    print_fields("=== DEAD (no production ref, no test ref) ===", dead)
    print_fields("=== TEST_ONLY (no production ref, used by tests) ===", test_only)
    if args.write_only:
        print_fields("=== WRITE_ONLY (production only assigns it, never reads it) ===", wonly)
    if args.all:
        print_fields("=== STILL USED IN PRODUCTION ===", [(f, "USED") for f in used])
    print(f"summary: dead={len(dead)} test_only={len(test_only)} "
          f"write_only={len(wonly)} used={len(used)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
