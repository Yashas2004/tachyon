#!/usr/bin/env python3
"""Checks every relative link in the repository's Markdown.

    tools/check_links.py [FILE.md ...]     (default: README.md and docs/**/*.md)

For each [text](target) outside code: the target file or directory must
exist, and a #fragment must name a heading in the target (or in the same
file for a bare #fragment), slugged the way GitHub renders heading anchors.
External links (http, https, mailto) are not fetched, so the check is
offline and deterministic. Prints each broken link and exits 1 if any.
"""

import pathlib
import re
import sys

REPO = pathlib.Path(__file__).resolve().parent.parent

LINK = re.compile(r"(?<!\!)\[(?:[^\[\]]|\[[^\]]*\])*\]\(([^)\s]+)(?:\s+\"[^\"]*\")?\)")
IMAGE = re.compile(r"!\[[^\]]*\]\(([^)\s]+)\)")
HEADING = re.compile(r"^(#{1,6})\s+(.*?)\s*#*\s*$")
FENCE = re.compile(r"^\s*(```|~~~)")
INLINE_CODE = re.compile(r"`[^`]*`")


def slug(text):
    """GitHub's heading anchor: rendered text, lowercased, punctuation other
    than '-' and '_' dropped, spaces turned into '-'."""
    text = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", text)  # links keep their text
    text = text.replace("`", "").replace("*", "")
    text = text.strip().lower()
    text = re.sub(r"[^\w\- ]", "", text)
    return text.replace(" ", "-")


def prose_lines(path):
    """The file's lines outside fenced code blocks, with their numbers."""
    fenced = False
    for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if FENCE.match(line):
            fenced = not fenced
            continue
        if not fenced:
            yield number, line


def anchors(path, cache={}):
    if path not in cache:
        seen = {}
        found = set()
        for _, line in prose_lines(path):
            match = HEADING.match(line)
            if not match:
                continue
            base = slug(match.group(2))
            count = seen.get(base, 0)
            seen[base] = count + 1
            found.add(base if count == 0 else f"{base}-{count}")
        cache[path] = found
    return cache[path]


def check(path):
    broken = []
    for number, line in prose_lines(path):
        line = INLINE_CODE.sub("", line)
        targets = [m.group(1) for m in LINK.finditer(line)]
        targets += [m.group(1) for m in IMAGE.finditer(line)]
        for target in targets:
            if re.match(r"^(https?|mailto):", target):
                continue
            file_part, _, fragment = target.partition("#")
            resolved = (path.parent / file_part).resolve() if file_part else path
            where = f"{path.relative_to(REPO)}:{number}"
            if not resolved.exists():
                broken.append(f"{where}: {target}: no such file")
                continue
            if fragment and resolved.suffix == ".md" and fragment not in anchors(resolved):
                broken.append(f"{where}: {target}: no heading #{fragment}")
    return broken


def main(argv):
    if len(argv) > 1:
        files = [pathlib.Path(a).resolve() for a in argv[1:]]
    else:
        readme = REPO / "README.md"
        files = ([readme] if readme.exists() else []) + sorted((REPO / "docs").rglob("*.md"))
    broken = []
    for path in files:
        broken += check(path)
    for line in broken:
        print(line)
    print(f"{len(files)} files checked, {len(broken)} broken links")
    return 1 if broken else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
