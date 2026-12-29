#!/usr/bin/env python3
"""Static check of the mutation lists: every row's target occurs exactly once, and every column
holds what mutate.sh reads from it.

    python3 -I scripts/mutation-targets.py REPO TSV...
    python3 -I scripts/mutation-targets.py --self-test

scripts/mutate.sh applies a row only when its `old` text occurs exactly once in its
file, and reports any other row as BROKEN "could not apply". So when code moves, the rows
that targeted it stop testing anything, and nobody notices in a list no gate runs. This
check reads every row the way mutate.sh does (bash `read` with IFS=tab collapses runs of
tabs; \\n, \\t and \\\\ in old and new stand for a newline, a tab and a backslash) and
fails on a row whose target is missing, occurs more than once, or equals its
replacement. It runs no tests.

The columns are file, old, new and package, then maybe build tags, then maybe go test
args. A lost tab, or an empty build tags column, moves what follows it one column to the
left: mutate.sh then tests a package named "integration", or takes "-run ^TestX$" for a
build tag and runs the whole package. So each column is checked for what belongs there.

--self-test plants each kind of bad row and fails unless the check rejects every one
and accepts a good row, so the gate is proven every time it runs.
"""
import os
import re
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


PACKAGE = re.compile(r"\./(?:[\w-]+/)+$")  # as the lists write one: ./internal/run/


def misplaced(repo, f):
    """What mutate.sh would read from the wrong column of the row f, "" when nothing."""
    if not 4 <= len(f) <= 6:
        return f"{len(f)} fields, need file, old, new and package, then maybe build tags and go test args"
    new, pkg, tags, args = f[2], f[3], f[4] if len(f) > 4 else "", f[5] if len(f) > 5 else ""
    if PACKAGE.search(new):
        return f"new ends in a package, so the tab before it is lost: {new[-100:]}"
    if not pkg.startswith("./") or not os.path.isdir(os.path.join(repo, pkg)):
        return f"the package column holds {pkg!r}, not a package's directory such as ./internal/run/"
    if tags and not re.fullmatch(r"\w+(,\w+)*", tags):
        return f"the build tags column holds {tags!r}, not a tag: args need one before them, unit where the test has none"
    if args and not args.startswith("-"):
        return f"the go test args column holds {args!r}, not a flag such as -run"
    return ""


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
                rows += 1
                why = misplaced(repo, f)
                if why:
                    print(f"BAD  {name} #{n}: {why}", file=out)
                    bad += 1
                    continue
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
    # Two rows of run-tests.tsv, whole and as they were written once: without the tab before the package.
    real = "internal/run/engine.go\tcase noLadder && len(lack) > 0:\t"
    news = ["case noLadder && len(lack) > 99:", "case (noLadder || true) && len(lack) > 0:"]
    rest = "./internal/run/\tintegration\t-run ^TestLab3BrokerLossAlonePreflight$\n"
    base = "p.go\treturn 1\treturn 0"
    cases = [
        ("a good row of 6 columns", real + news[0] + "\t" + rest, 0),
        ("another good row of 6 columns", real + news[1] + "\t" + rest, 0),
        ("a good row of 5 columns", base + "\t./p/\tintegration\n", 0),
        ("a row of 6 columns without the tab before the package", real + news[0] + rest, 1),
        ("another row of 6 columns without the tab before the package", real + news[1] + rest, 1),
        ("a row of 5 columns without the tab before the package", base + "./p/\tintegration\n", 1),
        ("a row without the tab before the build tags", base + "\t./p/integration\t-run ^TestA$\n", 1),
        ("a row without the tab before the args", base + "\t./p/\tunit-run ^TestA$\n", 1),
        ("a row with the args in the build tags column", base + "\t./p/\t\t-run ^TestA$\n", 1),
        ("a row with the package after the build tags", base + "\tunit\t./p/\t-run ^TestA$\n", 1),
        ("a row with the package after the args", base + "\t./p/\tunit\t./p/\n", 1),
        ("a row with a package in the replacement too", base + "./p/\t./p/\tunit\t-run ^TestA$\n", 1),
        ("a row with 7 columns", base + "\t./p/\tunit\t-run ^TestA$\t-race\n", 1),
        ("a row whose package doesn't exist", base + "\t./q/\n", 1),
        ("a row whose package lacks its ./", base + "\tp/\n", 1),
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
        os.makedirs(os.path.join(d, "internal", "run"))
        os.mkdir(os.path.join(d, "p"))
        with open(os.path.join(d, "p.go"), "w") as fh:
            fh.write(src)
        with open(os.path.join(d, "internal", "run", "engine.go"), "w") as fh:
            fh.write("package run\n\n\t\tcase noLadder && len(lack) > 0:\n")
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
