#!/usr/bin/env python3
"""
Bytecode level field usage audit for the Velo main source set.

Why this exists:
    `find_unused_fields.py` counts identifiers in source text, which is conservative: a field
    named `count` or `size` looks "used" because the word appears everywhere. This script
    resolves the truth from the compiled classes instead - javac / groovyc emit a
    getfield/putfield/getstatic/putstatic instruction for every field access, so the compiled
    code tells exactly which fields are read, which are only written, and which are never
    touched at all.

Usage:
    ./gradlew compileJava compileGroovy
    python3 scripts/field_usage_bytecode.py                 # human readable report
    python3 scripts/field_usage_bytecode.py --only-unused   # only the fields that are never read
    python3 scripts/field_usage_bytecode.py --json out.json # machine readable

Output per field:
    <declaring class>.<field>   reads=N writes=M   (users: the classes that touch it)

A field with reads=0 is written but never read - it cannot influence any behaviour and is a
removal candidate. A field with reads=0 and writes=0 is completely dead.

Note on field owners:
    javac emits the *accessing* class as the owner of an inherited static field
    (`Field io/velo/command/AGroup.log` for a field declared in BaseCommand), so every access
    is resolved through the class hierarchy before it is counted.
"""

import argparse
import json
import os
import re
import subprocess
import sys
from collections import defaultdict

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

CLASS_DIRS = [
    os.path.join(ROOT, "build/classes/java/main"),
    os.path.join(ROOT, "build/classes/groovy/main"),
]

# getfield / putfield / getstatic / putstatic with the field reference comment
INSTR = re.compile(
    r"^\s*\d+:\s*(getfield|putfield|getstatic|putstatic)\s+#\d+\s+//\s+Field\s+"
    r"(?:([\w/$]+)\.)?([\w$]+):"
)

# class header line: "public class io.velo.Foo extends io.velo.Bar {"
CLASS_HEADER = re.compile(
    r"^(?:[\w@.$]+\s+)*(?:class|interface|enum|record|@interface)\s+([\w.$]+)"
    r"(?:\s+extends\s+([\w.$<>]+))?"
    r"(?:\s+implements\s+[^{]*)?"
)

# a field declaration line inside a javap class body: "  private int x;"
FIELD_DECL = re.compile(
    r"^\s{2}(?:(?:public|protected|private|static|final|transient|volatile)\s+)*"
    r"([\w.$<>,\[\]?]+)\s+([\w$]+)(?:\s*=.*)?;$"
)

BATCH = 200


def all_class_files():
    files = []
    for d in CLASS_DIRS:
        if not os.path.isdir(d):
            continue
        for dirpath, dirnames, filenames in os.walk(d):
            dirnames[:] = [x for x in dirnames if x not in {".git", "build"}]
            for fn in filenames:
                if fn.endswith(".class"):
                    files.append(os.path.join(dirpath, fn))
    return sorted(files)


def javap_all(files):
    """Run javap over every class file, return the whole disassembly as text."""
    chunks = []
    for i in range(0, len(files), BATCH):
        try:
            out = subprocess.run(
                ["javap", "-p", "-c", "-constants", *files[i:i + BATCH]],
                capture_output=True, text=True, timeout=600, check=False,
            ).stdout
        except subprocess.TimeoutExpired:
            continue
        chunks.append(out)
    return "\n".join(chunks)


def parse_structure(text):
    """class -> {"super": str|None, "fields": set(names)}"""
    classes = {}
    current = None
    in_body = False
    for line in text.splitlines():
        if line.startswith("Compiled from"):
            current = None
            in_body = False
            continue
        hm = CLASS_HEADER.match(line)
        if hm and not line.startswith(" "):
            current = hm.group(1)
            classes[current] = {"super": hm.group(2), "fields": set()}
            in_body = True
            continue
        if current and in_body:
            if line.startswith("  ") and not line.startswith("   ") and line.rstrip().endswith(";"):
                fd = FIELD_DECL.match(line)
                if fd:
                    classes[current]["fields"].add(fd.group(2))
    return classes


def resolve_owner(owner, name, classes):
    """Walk the class hierarchy to find the class that declares the field."""
    seen = set()
    cur = owner
    while cur and cur not in seen:
        seen.add(cur)
        info = classes.get(cur)
        if info is None:
            return owner
        if name in info["fields"]:
            return cur
        cur = info["super"]
    return owner


def parse_accesses(text, classes):
    usage = defaultdict(lambda: {"reads": 0, "writes": 0, "users": set()})
    current = None
    for line in text.splitlines():
        if line.startswith("Compiled from"):
            current = None
            continue
        hm = CLASS_HEADER.match(line)
        if hm and not line.startswith(" "):
            current = hm.group(1)
            continue
        m = INSTR.match(line)
        if not m:
            continue
        kind, owner, name = m.group(1), m.group(2), m.group(3)
        owner = owner or current
        if not owner:
            continue
        owner = owner.replace("/", ".")
        declaring = resolve_owner(owner, name, classes)
        key = f"{declaring}.{name}"
        entry = usage[key]
        if kind in ("getfield", "getstatic"):
            entry["reads"] += 1
        else:
            entry["writes"] += 1
        if current:
            entry["users"].add(current)
    return usage


def main() -> int:
    parser = argparse.ArgumentParser(description="Field usage audit from compiled bytecode")
    parser.add_argument("--json", metavar="PATH", help="write the raw usage map as JSON")
    parser.add_argument("--only-unused", action="store_true",
                        help="only print fields that are never read")
    parser.add_argument("--skip-groovy-synthetic", action="store_true", default=True,
                        help="skip Groovy generated synthetic fields (default: on)")
    parser.add_argument("--classes", metavar="DIR", action="append",
                        help="class dir to scan, repeatable (default: the main source set)")
    args = parser.parse_args()

    global CLASS_DIRS
    if args.classes:
        CLASS_DIRS = [os.path.abspath(d) for d in args.classes]

    files = all_class_files()
    if not files:
        print(f"no compiled classes found - run ./gradlew compileJava compileGroovy", file=sys.stderr)
        return 1
    text = javap_all(files)
    classes = parse_structure(text)
    usage = parse_accesses(text, classes)

    out = {}
    for key, entry in usage.items():
        out[key] = {"reads": entry["reads"], "writes": entry["writes"],
                    "users": sorted(entry["users"])}

    if args.json:
        with open(args.json, "w", encoding="utf-8") as f:
            json.dump(out, f, indent=1, sort_keys=True)
        print(f"wrote {args.json} ({len(out)} fields)")

    def synthetic(key):
        return "$" in key.split(".")[-1]

    never_read = {k: v for k, v in out.items()
                  if v["reads"] == 0 and not (args.skip_groovy_synthetic and synthetic(k))}
    never_used = {k: v for k, v in never_read.items() if v["writes"] == 0}
    print(f"classes: {len(files)}  fields seen in bytecode: {len(out)}")
    print(f"never read (write-only or dead): {len(never_read)}")
    print(f"never touched at all: {len(never_used)}")
    if args.only_unused:
        print()
        for k in sorted(never_read):
            v = never_read[k]
            tag = "DEAD" if v["writes"] == 0 else "WRITE_ONLY"
            users = ", ".join(v["users"][:3])
            print(f"  {tag}  {k}  writes={v['writes']}  users={users}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
