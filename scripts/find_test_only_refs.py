#!/usr/bin/env python3
"""
Find main-source classes and members that are referenced only by tests - or not at all.

Why this exists:
    Before deleting a "dead" class, an AI agent must prove that no test and no script/config
    depends on it; after a refactor it is easy to leave a helper behind that only its own test
    references (RawBytesContent, ZippedLongArray, BoolReply and ErrorReplyException were all
    found this way). This script makes that audit mechanical over the whole repo instead of
    hand-grepping one class at a time.

Usage:
    python3 scripts/find_test_only_refs.py                  # audit root project main sources
    python3 scripts/find_test_only_refs.py --submodules     # include segment_common / segmentweb
    python3 scripts/find_test_only_refs.py --no-transitive  # only direct zero-production-ref hits
    python3 scripts/find_test_only_refs.py --method clusterNodesSlotRangeList
    python3 scripts/find_test_only_refs.py --list BoolReply

How it works:
    1. Collect main sources (src/main/java, src/main/groovy, dyn/src) and test sources
       (src/test/groovy, src/test/java, dyn/test). `dyn/src` is main code: the Groovy commands
       there are hot-reloaded at runtime.
    2. For every top-level class/interface/enum/record declared in a main source, count the files
       whose *code* mentions its simple name:
         - production refs: any other main file. Comments and string literals are stripped
           (strict mode, on by default), so commented-out code like a disabled `throw` no longer
           keeps a class "alive" - ErrorReplyException was exactly that case.
         - test refs: any test file.
         - other refs: non-source files (build.gradle, *.properties, *.sh, *.py, *.xml, *.conf,
           *.json) that mention the name. Scripts and configs can compile or load classes by
           name, which source-level matching alone would miss (io.velo.tools.* is kept in main
           only because scripts/*.sh run it).
    3. Transitive pass (on by default): a class also counts as test-only/dead when its only
       production referrers are themselves test-only/dead, so a whole unused cluster surfaces
       instead of only its leaves.

Output sections:
    TEST_ONLY   zero production code refs (strict and loose), at least one test ref, and no
                main() entry point. Candidate to delete together with its tests, or to move to
                the test source set. Some hits are intentional: io.velo.mock and
                io.velo.test.tools are test support kept in main on purpose.
    DEAD        zero refs anywhere, no main(). Candidate to delete.
    ENTRY_POINT zero refs, but the file declares `static void main(` - manually run tooling
                (perf harnesses, scripts/*.sh tools, io.velo.test.tools). Verify intent, do not
                blindly delete.
    ONLY_IN_COMMENTS_OR_STRINGS
                strict mode finds no code ref, but the loose index (comments and strings kept)
                does. Two very different causes that need human eyes: commented-out dead code
                (that is how ErrorReplyException was found), or Groovy hot-reload loading a
                class/script by a path *string* - `RefreshLoader.getScriptText(
                "/dyn/src/io/velo/script/ManageCommandHandle.groovy")` in MGroup. Never delete
                from this section without reading the referrer first.
    REAL_USE    reachable from production code (only printed with --all).

Known limitations - always read the code of a hit before deleting:
    - word-level matching on simple names: a name that collides with a common word is
      under-reported (candidates can be missed), and fully-qualified-only usage is invisible
    - only top-level declarations are audited; nested/inner classes are invisible, and methods
      are not audited at all - use --method for a member-level word check
    - Groovy *scripts* (top-level statements, no class declaration, like cluster/watch/Guarder.groovy
      and dyn/src/ext/tools/*) are real production code but invisible to the class-level closure;
      their references keep target classes in REAL_USE, which is the conservative direction
    - reflection and ServiceLoader-style registration are only covered through the name scan of
      config/script files

Exit code is 0 when the scan completes (findings are not errors).
"""

import argparse
import os
import re
import sys
from collections import defaultdict

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# main vs test source sets of the root project; `dyn/src` is hot-reloadable main code
MAIN_DIRS = ["src/main/java", "src/main/groovy", "dyn/src"]
TEST_DIRS = ["src/test/groovy", "src/test/java", "dyn/test"]

# standalone gradle submodules, only audited with --submodules (their sources are a separate
# library; their dead classes would otherwise dominate the report with root-irrelevant hits)
SUBMODULE_MAIN_DIRS = ["segment_common/src", "segmentweb/src"]
SUBMODULE_TEST_DIRS = ["segment_common/test", "segmentweb/test"]

SKIP_DIRS = {"bin", "build", ".git", ".gradle", "out", ".codegraph", ".context", "node_modules"}
SRC_EXT = (".java", ".groovy")

# non-source files that may reference a class by name (scripts, configs, build files)
OTHER_EXCLUDE_EXT = (".html", ".md", ".log", ".class", ".jar", ".png", ".jpg", ".csv")
OTHER_MAX_BYTES = 1_000_000

# a top-level declaration: annotations and modifiers, then class/interface/enum/record/@interface
TOP_DECL = re.compile(
    r"^(?:@\w+(?:\([^)]*\))?\s*)*"
    r"(?:public\s+|protected\s+|private\s+|abstract\s+|final\s+|static\s+|sealed\s+|non-sealed\s+|strictfp\s+)*"
    r"(?:class|interface|enum|record|@interface)\s+([A-Za-z_$][\w$]*)",
    re.MULTILINE,
)
WORD = re.compile(r"[A-Za-z_$][\w$]*")

# strict mode stripping: groovy/java triple quoted strings, block comments, line comments,
# then single/double quoted strings. Order matters: strip the big literals first so a
# quote inside a comment cannot open a fake string (and vice versa).
TRIPLE_STRING = re.compile(r"'''.*?'''|\"\"\".*?\"\"\"", re.DOTALL)
BLOCK_COMMENT = re.compile(r"/\*.*?\*/", re.DOTALL)
LINE_COMMENT = re.compile(r"(^|[^:])//[^\n]*", re.MULTILINE)
STRING = re.compile(r"'(?:\\.|[^'\\\n])*'|\"(?:\\.|[^\"\\\n])*\"", re.DOTALL)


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


def build_word_index(files, strict: bool):
    """One pass: word -> set of files whose *code* (comments/strings stripped) contains it."""
    index = defaultdict(set)
    for f in files:
        text = read(f)
        if strict:
            text = strip_comments_and_strings(text)
        for w in set(WORD.findall(text)):
            index[w].add(f)
    return index


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Find main-source classes/members referenced only by tests (or not at all)",
        epilog="Always read the code of a hit before deleting - see the module docstring for the "
               "known limitations (word matching, top-level classes only, reflection blind spots).",
    )
    parser.add_argument("--method", metavar="NAME",
                        help="member-level check: report where a method/field NAME is referenced")
    parser.add_argument("--list", metavar="NAME", dest="list_name",
                        help="list every file (sources, scripts, configs) mentioning NAME")
    parser.add_argument("--submodules", action="store_true",
                        help="include segment_common/segmentweb source sets")
    parser.add_argument("--no-strict", action="store_true",
                        help="do not strip comments/strings (commented-out code then counts as a ref)")
    parser.add_argument("--no-transitive", action="store_true",
                        help="only report classes with direct zero production refs (no closure)")
    parser.add_argument("--all", action="store_true",
                        help="also print the classes reachable from production code")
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

    strict = not args.no_strict
    main_index = build_word_index(main_files, strict)
    # loose index keeps comments and strings: a class mentioned only there is either dead
    # commented-out code or dynamically loaded by a path string (Groovy hot-reload) - the agent
    # must read the referrer to tell the two apart, so it gets its own output section
    loose_main_index = build_word_index(main_files, strict=False)
    test_index = build_word_index(test_files, strict)

    # non-source files: scripts/configs may load or compile a class by name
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
    # never report this script itself as an "other" referrer of names used in its examples
    other_index = {w: {f for f in fs if not f.endswith("find_test_only_refs.py")}
                   for w, fs in other_index.items()}

    # declarations: (package, simple name) -> file
    class_file = {}
    file_classes = {}
    for f in main_files:
        raw = read(f)
        pkg_m = re.search(r"^\s*package\s+([\w.]+)", raw, re.MULTILINE)
        pkg = pkg_m.group(1) if pkg_m else ""
        names = list(dict.fromkeys(TOP_DECL.findall(raw)))
        file_classes[f] = (pkg, names)
        for n in names:
            class_file[(pkg, n)] = f

    def production_refs(name: str, own_file: str, index):
        return {f for f in index.get(name, set()) if f != own_file}

    # files with their own main() entry point: manually run tooling is not dead just because
    # nothing references it (perf harnesses, scripts/*.sh tools, io.velo.test.tools)
    files_with_main = {f for f in main_files if re.search(r"static\s+(void|def)\s+main\s*\(", read(f))}

    # seed: classes with no strict production refs split by the loose index and main()
    test_only = set()
    dead = set()
    entry_points = set()
    suspects = {}  # (pkg, name) -> loose referrer files
    for (pkg, name), f in class_file.items():
        strict_refs = production_refs(name, f, main_index)
        if strict_refs:
            continue
        loose_refs = production_refs(name, f, loose_main_index)
        if loose_refs:
            suspects[(pkg, name)] = sorted(loose_refs)
        elif f in files_with_main:
            entry_points.add((pkg, name))
        elif test_index.get(name):
            test_only.add((pkg, name))
        else:
            dead.add((pkg, name))

    # closure: keep growing while every strict production referrer of a class is itself
    # test-only/dead. a referrer file qualifies only when it declares at least one top-level
    # class and ALL of them are already test-only/dead: a file with no declarations is a Groovy
    # script (cluster/watch/Guarder.groovy, dyn/src/ext/tools/*) and a very real referrer, and
    # one production class sharing a file with a test-only class also keeps that class alive.
    if not args.no_transitive:
        changed = True
        while changed:
            changed = False
            for (pkg, name), f in class_file.items():
                if (pkg, name) in test_only or (pkg, name) in dead:
                    continue
                refs = production_refs(name, f, main_index)
                if not refs:
                    continue
                if all(file_classes[rf][1]
                       and all((file_classes[rf][0], c) in test_only | dead for c in file_classes[rf][1])
                       for rf in refs):
                    if f in files_with_main:
                        entry_points.add((pkg, name))
                    elif test_index.get(name):
                        test_only.add((pkg, name))
                    else:
                        dead.add((pkg, name))
                    changed = True

    def rel(path):
        return os.path.relpath(path, ROOT)

    def print_members(section_title, members):
        if not members:
            print(f"{section_title}\n  (none)\n")
            return
        print(section_title)
        for pkg, name in sorted(members):
            f = class_file[(pkg, name)]
            trefs = test_index.get(name, set())
            orefs = other_index.get(name, set())
            line = f"  {pkg}.{name}   [{rel(f)}]  tests={len(trefs)}"
            if orefs:
                line += f"  other={len(orefs)}"
            print(line)
            for t in sorted(trefs)[:5]:
                print(f"      test : {rel(t)}")
            if len(trefs) > 5:
                print(f"      ... +{len(trefs) - 5} more test files")
            for o in sorted(orefs):
                print(f"      other: {rel(o)}")
            if (pkg, name) in suspects:
                for s in suspects[(pkg, name)][:5]:
                    print(f"      loose: {rel(s)}")
        print()

    if args.method or args.list_name:
        name = args.method or args.list_name
        mrefs = main_index.get(name, set())
        trefs = test_index.get(name, set())
        orefs = other_index.get(name, set())
        mode = "member" if args.method else "name"
        print(f"=== refs for {mode} '{name}' (strict={strict}) ===")
        print(f"  production files : {len(mrefs)}")
        for f in sorted(mrefs)[:10]:
            print(f"      {rel(f)}")
        print(f"  test files       : {len(trefs)}")
        for f in sorted(trefs)[:10]:
            print(f"      {rel(f)}")
        print(f"  scripts/configs  : {len(orefs)}")
        for f in sorted(orefs)[:10]:
            print(f"      {rel(f)}")
        if not mrefs and trefs:
            print("  -> referenced only by tests: candidate for deletion with its tests")
        elif not mrefs and not trefs and not orefs:
            print("  -> no references found at all: dead")
        return 0

    real_use = set(class_file) - test_only - dead - entry_points - set(suspects)

    print(f"mode: strict={strict} transitive={not args.no_transitive} "
          f"submodules={args.submodules} main_files={len(main_files)} test_files={len(test_files)}")
    print()
    print_members("=== TEST_ONLY (no production refs at all, referenced by tests) ===", test_only)
    print_members("=== DEAD (no production refs, no test refs, no main) ===", dead)
    print_members("=== ENTRY_POINT (no refs, but the file has its own main() - verify intent) ===",
                  entry_points)
    print_members("=== ONLY_IN_COMMENTS_OR_STRINGS (read the referrer: dead commented-out code or "
                  "Groovy loaded by path string?) ===", suspects)
    if args.all:
        print_members("=== REAL_USE (reachable from production code) ===", real_use)
    print(f"summary: test_only={len(test_only)} dead={len(dead)} entry_point={len(entry_points)} "
          f"suspect={len(suspects)} real_use={len(real_use)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
