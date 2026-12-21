#!/usr/bin/env python3
"""Static check of the mutation lists: every row's target occurs exactly once.

    python3 -I scripts/mutation-targets.py REPO TSV...
    python3 -I scripts/mutation-targets.py --self-test

scripts/mutate.sh applies a row only when its `old` text occurs exactly once in its
file, and reports any other row as BROKEN "could not apply". So when code moves, the rows
that targeted it stop testing anything, and nobody notices in a list no gate runs. This
check reads every row the way mutate.sh does (bash `read` with IFS=tab collapses runs of
tabs; \\n, \\t and \\\\ in old and new stand for a newline, a tab and a backslash) and
fails on a row whose target is missing, occurs more than once, or equals its
replacement. It runs no tests.

--self-test plants each kind of bad row and fails unless the check rejects every one
and accepts a good row, so the gate is proven every time it runs.
"""
import os
import sys
import tempfile


def unesc(x):
    # The same rule as mutate.sh's apply step.
    out, i = [], 0
    while i < len(x):
        if x[i] == "\\" and i + 1 < len(x) and x[i + 1] in "nt\\":
            out.append({"n": "\n", "t": "\t", "\\": "\\"}[x[i + 1]])
            i += 2
        else:
            out.append(x[i])
            i += 1
    return "".join(out)


def check(repo, tsvs, out=sys.stdout):
    """Prints one line per bad row and a total; returns (rows, bad)."""
    rows = bad = 0
    for t in tsvs:
        n = 0
        with open(t) as fh:
            for line in fh:
                line = line.rstrip("\n")
                if line == "" or line.startswith("#"):
                    continue
                n += 1
                f = [x for x in line.split("\t") if x != ""]
                name = os.path.basename(t)
                if len(f) < 4:
                    print(f"BAD  {name} #{n}: {len(f)} fields, need file, old, new and package", file=out)
                    bad += 1
                    continue
                rows += 1
                path, old, new = f[0], unesc(f[1]), unesc(f[2])
                try:
                    with open(os.path.join(repo, path)) as src:
                        s = src.read()
                except OSError as e:
                    print(f"BAD  {name} #{n}: {e}", file=out)
                    bad += 1
                    continue
                c = s.count(old)
                if c != 1:
                    print(f"BAD  {name} #{n}: {path}: target occurs {c} times, need 1: {f[1][:100]}", file=out)
                    bad += 1
                elif old == new:
                    print(f"BAD  {name} #{n}: {path}: new is the same as old: {f[1][:100]}", file=out)
                    bad += 1
    return rows, bad


def self_test():
    src = "package p\n\nfunc a() int { return 1 }\n\nfunc b() int {\n\treturn 2\n}\n// x\n// x\n// x\n"
    cases = [
        ("a good row", "p.go\treturn 1\treturn 0\t./p/\n", 0),
        ("a multi-line good row", "p.go\tfunc b() int {\\n\\treturn 2\treturn 3\t./p/\n", 0),
        ("a stale row", "p.go\treturn 9\treturn 0\t./p/\n", 1),
        ("a row whose target occurs 3 times", "p.go\t// x\t// y\t./p/\n", 1),
        ("a row whose new equals old", "p.go\treturn 1\treturn 1\t./p/\n", 1),
        ("a row with too few fields", "p.go\treturn 1\treturn 0\n", 1),
        ("a row naming a missing file", "q.go\treturn 1\treturn 0\t./p/\n", 1),
    ]
    failures = 0
    with tempfile.TemporaryDirectory() as d:
        with open(os.path.join(d, "p.go"), "w") as fh:
            fh.write(src)
        for what, row, want_bad in cases:
            tsv = os.path.join(d, "rows.tsv")
            with open(tsv, "w") as fh:
                fh.write("# comment\n\n" + row)
            with open(os.devnull, "w") as quiet:
                rows, bad = check(d, [tsv], out=quiet)
            if bad != want_bad:
                print(f"SELF-TEST FAIL: {what}: {bad} bad, want {want_bad}")
                failures += 1
    if failures:
        return 1
    print(f"self-test: {len(cases)} cases, each judged as planted")
    return 0


def main(argv):
    if argv[1:] == ["--self-test"]:
        return self_test()
    if len(argv) < 3:
        print("usage: mutation-targets.py REPO TSV... | --self-test", file=sys.stderr)
        return 2
    rows, bad = check(argv[1], argv[2:])
    print(f"mutation targets: {len(argv) - 2} lists, {rows} rows, {bad} bad")
    if rows == 0:
        print("ERROR: no rows checked", file=sys.stderr)
        return 1
    return 1 if bad else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
