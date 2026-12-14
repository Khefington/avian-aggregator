#!/usr/bin/env python3
"""Checks docs/architecture.md against the code, so the diagrams can't silently drift.

For every Mermaid diagram it checks that:
- each class named (a participant, a class box, or Class.method in a note) has a source file,
- each method on an arrow (A->>B: method(...)) is declared in B, or in a class B extends,
- each method listed in a class box is declared in that class,
- each topic name (avian.*) is defined in Topics.java.

Run from the repository root: python3 docs/check-diagrams.py   (exit code 1 on any problem)
"""
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
DOC = ROOT / "docs" / "architecture.md"
SOURCES = {p.stem: p for p in ROOT.glob("app/**/src/**/*")
           if p.suffix in (".java", ".ts", ".tsx") and not {"node_modules", "target"} & set(p.parts)}
TOPICS = set(re.findall(r'"(avian\.[a-z.]+)"', (ROOT / "app/common/src/main/java/io/avian/common/Topics.java").read_text()))
DECL = r'^\s*(?:@\w+\s+)*(?:(?:public|protected|private|static|final|abstract|synchronized|default)\s+)*' \
       r'(?:<[^>]+>\s+)?[\w<>\[\], ?]+\s+{name}\s*\('
problems = []


def declares(cls, method, seen=()):
    """True if cls (or a class it extends) declares method; TS files just need to mention it."""
    path = SOURCES.get(cls)
    if path is None:
        return False
    text = path.read_text()
    if path.suffix != ".java":
        return re.search(r'\b' + re.escape(method) + r'\b', text) is not None
    if re.search(DECL.format(name=re.escape(method)), text, re.M):
        return True
    parent = re.search(r'\bextends\s+(\w+)', text)
    return bool(parent and parent.group(1) not in seen and declares(parent.group(1), method, seen + (cls,)))


def need_class(name, where):
    if name not in SOURCES:
        problems.append(f"{where}: no source file for class {name}")


blocks = re.findall(r"```mermaid\n(.*?)```", DOC.read_text(), re.S)
for n, block in enumerate(blocks, 1):
    where = f"diagram {n}"
    for topic in re.findall(r'\bavian\.[a-z]+(?:\.[a-z]+)*', block):
        if topic not in TOPICS:
            problems.append(f"{where}: unknown topic {topic}")
    if block.startswith("sequenceDiagram"):
        alias = {}
        for a, name in re.findall(r'^\s*participant (\w+) as (.+)$', block, re.M):
            alias[a] = name.strip()
            if re.fullmatch(r'[A-Z]\w+', name.strip()):
                need_class(name.strip(), where)
        for src, dst, text in re.findall(r'^\s*(\w+)-{1,2}>>(\w+):\s*(.+)$', block, re.M):
            m = re.match(r'(\w+)\(', text)
            target = alias.get(dst, dst)
            if m and re.fullmatch(r'[A-Z]\w+', target) and not declares(target, m.group(1)):
                problems.append(f"{where}: {target} has no method {m.group(1)}()")
    if block.startswith("classDiagram"):
        for cls, body in re.findall(r'^\s*class (\w+)(?:~\w+~)?\s*\{(.*?)\}', block, re.M | re.S):
            need_class(cls, where)
            for method in re.findall(r'^\s*[+\-#~](\w+)\(', body, re.M):
                if not declares(cls, method):
                    problems.append(f"{where}: {cls} has no method {method}()")
        for cls in re.findall(r'^\s*class (\w+)\s*$', block, re.M):
            need_class(cls, where)
    for cls, method in re.findall(r'\b([A-Z]\w+)\.(\w+)\b', block):
        if cls in SOURCES and not declares(cls, method):
            problems.append(f"{where}: {cls} has no method {method}()")

print(f"checked {len(blocks)} diagrams against {len(SOURCES)} source files")
for p in problems:
    print("PROBLEM", p)
sys.exit(1 if problems else 0)
