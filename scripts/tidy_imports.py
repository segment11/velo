#!/usr/bin/env python3
"""
Audit and clean Java/Groovy imports and basic code-style hygiene across Velo sources.

Why this exists:
    Keeps imports aligned with AGENTS.md across Java and Groovy sources without relying on
    manual IDE formatting:
      - Group order: java.* -> javax.* -> third-party -> io.velo.* -> import static
      - Single blank line between groups, sorted alphabetically within each group
      - No duplicate, unused, or wildcard imports (while preserving imports referenced by
        Javadoc {@link ...} comments)
    Also optionally checks for non-canonical `final static` ordering and orphaned Javadoc
    blocks.

Usage:
    python3 scripts/tidy_imports.py                     # check all main + test sources (dry-run)
    python3 scripts/tidy_imports.py --fix               # apply import cleanups in place
    python3 scripts/tidy_imports.py --main-only         # only src/main/java, src/main/groovy, dyn/src
    python3 scripts/tidy_imports.py --test-only         # only src/test/groovy, dyn/test
    python3 scripts/tidy_imports.py --check-style       # also report `final static` and orphaned Javadoc
    python3 scripts/tidy_imports.py --dir /path/to/repo # custom repository root

Exit codes:
    0   all checked files are clean (or were fixed with --fix)
    1   one or more violations were found in check mode

Known limitations:
    - Unused import detection is word-level on simple names across the file body (including
      comments/Javadoc, so {@link ...} references are safely preserved).
    - Wildcard expansion resolves top-level classes declared in project packages (`io.velo.*`);
      non-project wildcard imports are reported but not auto-expanded.
    - Files with comments interleaved inside the top-level import block are skipped safely.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from pathlib import Path

MAIN_ROOTS = ("src/main/java", "src/main/groovy", "dyn/src")
TEST_ROOTS = ("src/test/groovy", "dyn/test")

PACKAGE_RE = re.compile(r"^\s*package\s+([\w.]+)")
WILDCARD_RE = re.compile(r"^import\s+(static\s+)?([\w.]+)\.\*\s*;?$")
SINGLE_IMPORT_RE = re.compile(r"^import\s+(?:static\s+)?[\w.]+\.(\w+)(?:\s+as\s+(\w+))?\s*;?$")
FINAL_STATIC_RE = re.compile(r"\bfinal\s+static\b")
ORPHANED_JAVADOC_RE = re.compile(
    r"/\*\*[^*]*\*+(?:[^/*][^*]*\*+)*/[ \t]*\n(?:[ \t]*\n)*[ \t]*/\*\*"
)


def classify_import(line: str) -> int:
    """Return group rank: java.* (0), javax.* (1), third-party (2), io.velo.* (3), static (4)."""
    s = line.strip()
    if s.startswith("import static "):
        return 4
    pkg = s[len("import "):].rstrip(";").strip()
    if pkg.startswith("java."):
        return 0
    if pkg.startswith("javax."):
        return 1
    if pkg.startswith("io.velo."):
        return 3
    return 2


def collect_project_classes(repo_root: Path) -> dict[str, set[str]]:
    """Map each project package name to its declared top-level class names."""
    pkg_classes: dict[str, set[str]] = {}
    for rel in (*MAIN_ROOTS, *TEST_ROOTS):
        base = repo_root / rel
        if not base.exists():
            continue
        for dp, _, fns in os.walk(base):
            rel_pkg = os.path.relpath(dp, base).replace(os.sep, ".")
            for fn in fns:
                if fn.endswith((".java", ".groovy")):
                    pkg_classes.setdefault(rel_pkg, set()).add(fn.rsplit(".", 1)[0])
    return pkg_classes


def process_imports(
    path: Path, pkg_classes: dict[str, set[str]], fix: bool
) -> tuple[bool, list[str]]:
    """Check (and optionally fix) top-level imports in a single Java or Groovy file."""
    orig = path.read_text(encoding="utf-8")
    lines = orig.splitlines(keepends=True)
    if not lines:
        return False, []

    pkg_idx = -1
    cur_pkg = ""
    for i, line in enumerate(lines):
        m = PACKAGE_RE.match(line)
        if m:
            pkg_idx = i
            cur_pkg = m.group(1)
            break

    first_imp = -1
    last_imp = -1
    i = pkg_idx + 1
    while i < len(lines):
        s = lines[i].strip()
        if s == "":
            i += 1
            continue
        if s.startswith("import "):
            if first_imp == -1:
                first_imp = i
            last_imp = i
            i += 1
            continue
        break

    if first_imp == -1:
        return False, []

    imp_lines: list[str] = []
    for idx in range(first_imp, last_imp + 1):
        s = lines[idx].strip()
        if s.startswith("import "):
            imp_lines.append(s)
        elif s != "":
            # Comment or directive interleaved inside the import block; skip safely.
            return False, []

    body = "".join(lines[last_imp + 1 :])
    issues: list[str] = []

    explicit_names: set[str] = set()
    for s in imp_lines:
        m = SINGLE_IMPORT_RE.match(s)
        if m:
            explicit_names.add(m.group(2) or m.group(1))
    same_pkg_names = pkg_classes.get(cur_pkg, set())

    seen: set[str] = set()
    kept: list[str] = []
    is_java = path.suffix == ".java"
    semi = ";" if is_java else ""

    for s in imp_lines:
        if s in seen:
            issues.append(f"duplicate import: {s}")
            continue
        seen.add(s)

        wm = WILDCARD_RE.match(s)
        if wm:
            is_static, pkg = bool(wm.group(1)), wm.group(2)
            if not is_static and pkg in pkg_classes:
                issues.append(f"wildcard import (expandable): {s}")
                for cls in sorted(pkg_classes[pkg]):
                    if cls in explicit_names or cls in same_pkg_names:
                        continue
                    if re.search(r"\b" + re.escape(cls) + r"\b", body):
                        kept.append(f"import {pkg}.{cls}{semi}")
                        explicit_names.add(cls)
            else:
                issues.append(f"wildcard import: {s}")
                kept.append(s)
            continue

        sm = SINGLE_IMPORT_RE.match(s)
        if sm:
            ident = sm.group(2) or sm.group(1)
            if not re.search(r"\b" + re.escape(ident) + r"\b", body):
                issues.append(f"unused import: {s}")
                continue
        kept.append(s)

    groups: dict[int, list[str]] = {}
    for s in sorted(set(kept)):
        groups.setdefault(classify_import(s), []).append(s)

    new_block: list[str] = []
    for g in sorted(groups.keys()):
        if new_block:
            new_block.append("\n")
        for s in sorted(groups[g]):
            new_block.append(s + "\n")

    prefix = lines[:first_imp]
    suffix = lines[last_imp + 1 :]
    if not new_block:
        while prefix and prefix[-1].strip() == "":
            prefix.pop()
        while suffix and suffix[0].strip() == "":
            suffix.pop(0)
        new_content = "".join(prefix) + ("\n" if prefix and suffix else "") + "".join(suffix)
    else:
        new_content = "".join(prefix) + "".join(new_block) + "".join(suffix)

    changed = new_content != orig
    if changed and not issues:
        issues.append("import grouping/order not normalized")

    if changed and fix:
        path.write_text(new_content, encoding="utf-8")

    return changed, issues


def check_extra_style(path: Path) -> list[str]:
    """Report non-canonical `final static` order and orphaned consecutive Javadoc blocks."""
    issues: list[str] = []
    text = path.read_text(encoding="utf-8")
    for lineno, line in enumerate(text.splitlines(), 1):
        s = line.strip()
        if not s.startswith(("*", "//", "/*")) and FINAL_STATIC_RE.search(line):
            issues.append(f"L{lineno}: non-canonical `final static` (prefer `static final`)")
    for m in ORPHANED_JAVADOC_RE.finditer(text):
        lineno = text[: m.start()].count("\n") + 1
        issues.append(f"L{lineno}: orphaned consecutive Javadoc block")
    return issues


def main() -> int:
    parser = argparse.ArgumentParser(description="Audit and tidy Java/Groovy imports across Velo.")
    parser.add_argument("--dir", default=".", help="Repository root directory (default: .)")
    parser.add_argument("--fix", action="store_true", help="Rewrite files in place to fix imports")
    parser.add_argument("--main-only", action="store_true", help="Only scan main source roots")
    parser.add_argument("--test-only", action="store_true", help="Only scan test source roots")
    parser.add_argument(
        "--check-style",
        action="store_true",
        help="Also report `final static` ordering and orphaned Javadoc blocks",
    )
    args = parser.parse_args()

    repo_root = Path(args.dir).resolve()
    if args.main_only and args.test_only:
        parser.error("--main-only and --test-only are mutually exclusive")
    roots = MAIN_ROOTS if args.main_only else TEST_ROOTS if args.test_only else (*MAIN_ROOTS, *TEST_ROOTS)

    pkg_classes = collect_project_classes(repo_root)
    files_checked = 0
    files_with_issues = 0
    total_issues = 0

    for rel in roots:
        base = repo_root / rel
        if not base.exists():
            continue
        for dp, _, fns in os.walk(base):
            for fn in sorted(fns):
                if not fn.endswith((".java", ".groovy")):
                    continue
                p = Path(dp) / fn
                files_checked += 1
                changed, issues = process_imports(p, pkg_classes, fix=args.fix)
                if args.check_style and p.suffix == ".java":
                    issues.extend(check_extra_style(p))
                if issues:
                    files_with_issues += 1
                    total_issues += len(issues)
                    rel_path = p.relative_to(repo_root)
                    tag = "FIXED" if (args.fix and changed) else "ISSUE"
                    for msg in issues:
                        print(f"[{tag}] {rel_path}: {msg}")

    mode = "fix" if args.fix else "check"
    print(f"\nSummary ({mode}): checked={files_checked} files, affected={files_with_issues}, issues={total_issues}")
    return 0 if (args.fix or total_issues == 0) else 1


if __name__ == "__main__":
    sys.exit(main())
