# `understudy report <dir>`: rebuild a run's outputs from its `run.json` (M6, slice 6.1)

Status: design, 2026-12-26. Pre-approved under the autonomous roadmap (decision 1, merge on green).
Plan row: `~/.claude/plans/prancy-churning-horizon-…md`, 6.1. Earlier notes: the M6 section of
`~/.claude/plans/if-there-s-nothing-left-delegated-conway-…md`.

## Intent

The README promises `understudy report <dir>`: "Rebuilds the report from a results folder". It
exists so that a results folder stays useful after the run:
- an operator who deleted or edited `report.md` or a CSV gets it back;
- a newer Understudy renders an old run with its newer report code. 6.5's HTML report will rely
  on this, and so will any later fix to a report table.

`run.json` is meant to be the source of truth: `internal/report/report.go:1` says the other files
are "derived from it". Today that isn't quite true. Two of the facts the outputs state come from
the running binary, and one is never saved:
- `tunings.csv`'s observer rows read the package variable `consume.Settings`
  (`report.go:338-340`), not the run.
- Its producer and replay-reader rows take their client IDs from the constant `replay.ClientID`
  and the literal `"understudy-replay-reader"` (`report.go:343`, `:346`).
- Its generator rows name the generator's config file through
  `filepath.Base(r.Config.Source.Generator.Config)` (`report.go:319-321`). `Generator.Config` is
  tagged `json:"-"` (`internal/config/config.go:103`), so after a round trip through `run.json`
  the name is "".
- `report.md`'s prose states three numbers about the run from the binary. The builder check
  found them (2026-12-26):
  - "the producer's buffer (50,000 records or 32 MB)" (`markdown.go:354`), from
    `internal/replay/producer.go`'s limits;
  - "1,000,000 records were already waiting for the group" (`markdown.go:329`), from
    `maxGroupHeld` (`internal/replay/groupjoin.go:12`);
  - "reads cluster metadata every second" (`markdown.go:586`).

A rebuild by the same build that wrote the folder would match today, apart from the generator
file name. But a rebuild by a later build would state that build's settings as the old run's.
That is the failure this slice exists to prevent.

## Goals

- **G1. `understudy report <dir>` rewrites every derived output** from `<dir>/run.json` alone:
  `summary.csv`, `steps.csv`, `timeseries.csv`, `hardware.csv`, `tunings.csv` and `report.md`.
  It never writes `run.json`. It needs no config file, no cluster and no network.
- **G2. Byte for byte.** For the build that wrote a results folder, `report` on that folder
  reproduces each derived file byte for byte. This holds in every mode (observe, mirror, shadow)
  and every status (complete, aborted, failed), on any machine and in any time zone.
- **G3. Every fact about the run comes from `run.json`.** That covers every setting, ID, name,
  number and time the outputs state as what the run did. Only the report's own presentation
  comes from the binary: headers, wording, ordering and formatting.
- **G4. What can't be rebuilt faithfully is refused,** with a message saying why:
  - no `run.json`;
  - one that isn't valid JSON;
  - one with a field this build doesn't know;
  - a `schema_version` this build doesn't rebuild.
- **G5. The docs stop calling `report` unbuilt, and the README's results table names the
  files Understudy writes:** `run.json`, not `results.json`, and `report.md`, not `summary.md`.

## Non-goals

- `run.yaml` and `understudy rerun` (6.2). `report` reads `run.json` only.
- `report.html` and reading `output.formats` (6.5). When the HTML report lands, `report` gains
  it as one more derived file, by the same path.
- Rebuilding results folders written before this slice (schema 11 and earlier). They lack the
  facts G3 needs, so they are refused (D4). Their own outputs are still in the folder.
- An `--out` flag, a `run.json` path in place of `<dir>`, or rebuilding several folders in one
  call.

## Anti-goals (a failure even if the command works)

- A rebuild that states something the current binary knows as a fact about the run: its client
  settings, its client IDs, its defaults.
- A rebuild that silently drops a field it doesn't know (a `run.json` from a newer build) and
  writes a shorter report as if it were the whole run.
- Anything that changes `run.json`, or makes a run's test hash differ.

## Approaches

1. **Chosen: make `run.json` complete, then derive from the decoded copy.**
   - Schema 12 stores the facts that come from the binary today (D1).
   - `report` decodes `run.json` strictly and runs the same derivation functions `run` uses (D2).
   - One code path writes the outputs for both commands. The byte-for-byte property is pinned
     by golden tests: write, then rebuild, then compare (D5).
2. **Rejected: keep schema 11 and fill the gaps from the binary at rebuild time.** It is no work,
   but it is the anti-goal: an old run re-reported by a new build would claim the new build's
   observer settings. The generator file name would stay lost.
3. **Rejected: make `run` itself derive its outputs from a marshal-and-decode of the result.**
   That would make `run`'s outputs and `report`'s equal by construction, but it hides loss
   instead of catching it. A field that doesn't survive the round trip would vanish from both,
   and no comparison would see it. Approach 1's golden test compares the in-memory result's
   outputs with the rebuild's, so a lossy field fails a test.

## Design

### D1. Schema 12: the facts the outputs take from the binary today

`run.ResultSchemaVersion` becomes 12, and the history comment at `internal/run/result.go:17`
gains its line.
- **`observer`** (top level, map of string to string): the observer consumer's settings as the
  run used them. That is `consume.Settings` at run time, `client.id` included. In a replay it
  also has fetch.max.partition.bytes (D10 of the spec on record sizes). It is written in every
  mode and every status. `tunings.csv`'s observer rows read it.
- **`generator_file`** (top level, string, omitted when empty): `source.generator.config` exactly
  as the config file wrote it (observe mode). `tunings.csv`'s generator rows name
  `filepath.Base` of it, as today. It is a field of `run.Result`, not a change to
  `Generator.Config`'s `json:"-"` tag, because `Config.Hash` encodes the config through its JSON
  tags. Serialising the path there would change the test hash of every observe-mode config, and
  the tag's comment (config.go:99-100) says the path is deliberately not part of the test's
  identity.
- **`replay.reader` gains `client.id`**: the client ID the replay reader used,
  `understudy-replay-reader` today. It is set where the reader's settings map is built for each
  mode: `replay.ReaderSettings` (mirror) and `replay.TailSettings` (shadow). Those must state
  the ID that `reader.go:190` and `tail.go:307`/`:342` pass to `kgo.ClientID`, from one shared
  constant, so the two can't drift.
- **`tunings.csv`'s producer resource** reads `r.Replay.Producer["client.id"]`, which is already
  stored. Its replay-reader resource reads `r.Replay.Reader["client.id"]`. Neither reads a
  constant.

- **`report.md`'s three numbers** (Intent):
  - The buffer limits read the stored `replay.producer` values `max.buffered.records` and
    `buffer.memory`. The number is the value's leading integer, before its option-name suffix.
  - The poll interval reads `broker_loss.poll_interval_ms`, which is already stored.
  - The group-join cap is new: **`consumer.max_held`** (integer). It is `maxGroupHeld` as the run
    used it, written whenever the own group is on. My call: it describes the group as the run set
    it up, which is what `ConsumerInfo` holds.
  Each of the three gets D5's "from the file" test.

No other field is added. If the builder's audit (D6) finds another fact an output takes from
outside `r`, it is added the same way and listed in the PR.

### D2. One derivation path

- `report.Write(dir, r)` keeps its signature and output. It writes `run.json`, then the derived
  files through a function `report` also calls.
- The rebuild:
  1. reads `<dir>/run.json`;
  2. decodes it strictly (D4);
  3. writes the derived files into `<dir>` with that function.
- `report.Files` stays the list of every output. The derived list is `Files` without `run.json`,
  and both commands use it, so a file added later (6.5's HTML) is rebuilt without a second list
  to keep in step.

### D3. The command

```
understudy report <dir>
```

- **Reads** `<dir>/run.json`. **Writes** the six derived files into `<dir>`, replacing what is
  there, and leaves every other file alone. Before replacing a file it compares the old bytes,
  so it can say whether the file changed.
- **Prints**, on stdout:
  ```
  rebuilt results/20261226T101500Z-m2-keepup-laptop-docker from run.json (schema 12, complete)
    summary.csv     same
    steps.csv       same
    timeseries.csv  same
    hardware.csv    same
    tunings.csv     same
    report.md       updated
  ```
  - `same`: the bytes on disk were already these.
  - `updated`: they differed.
  - `written`: the file was missing.
  The wording above is my call. The builder keeps the three states and one line per file.
- **Exit codes** follow `cmd/understudy/main.go:39-40`:
  - 0: rebuilt, whatever the per-file states;
  - 1: refused (D4), or a write failed;
  - 2: a usage error (no `<dir>`, more than one argument, or an unknown flag).
- **Usage:** `understudy help` lists `report <dir>`, with the README's wording: "Rebuilds the
  report from a results folder".

### D4. What it refuses

Each refusal exits 1, names the file and says why, and writes nothing.
- `<dir>` or `<dir>/run.json` missing.
- `run.json` not valid JSON, or not one JSON object.
- A field this build doesn't know. Decoding uses `DisallowUnknownFields`, so a `run.json` from a
  newer build, or one edited by hand, is never rendered short.
- A `schema_version` outside what this build rebuilds:
  - a newer version says it was written by a newer Understudy;
  - an older one says it predates schema 12 and that its own outputs are still in the folder.
  - This slice rebuilds 12 only. A later slice that bumps the schema decides whether older
    versions still rebuild, and adds a fixture for each it keeps.
- A failed write after some files were replaced exits 1 and names the file it failed on.
  Writes are not made atomic: the rebuild can simply be rerun, because `run.json` is untouched.

### D5. Tests that pin G2 and G3

- **Golden, every fixture.** `internal/report/report_test.go`'s fixture results cover each mode
  and status (add fixtures where a branch has none). For each one:
  - `Write` to a temp dir, copy the dir, rebuild the copy, and compare every derived file byte
    for byte;
  - decoding the written `run.json` and encoding it again gives the same bytes. This proves the
    decode loses nothing that is in the file.
- **From the file, not the binary.** Change a stored fact in a written `run.json`, rebuild, and
  check that the output shows the changed value:
  - an observer setting;
  - `generator_file`;
  - the producer's and the reader's `client.id`.
  This is the test that can see a rebuild reading the binary. A same-build golden comparison
  can't, because the binary's value and the stored value are equal there.
- **Time zones.** Rebuild under a different `TZ` (or `time.Local`) from the one that wrote the
  folder, and the outputs are equal.
- **Refusals:** each case in D4, with its message and exit code. No derived file is written.
- **CLI:** `report` with no argument, with two, with an unknown flag, and on a good folder (exit 0
  and the per-file lines, including `updated` and `written`).
- **Live (`make it-aio`):** real runs give real values: times, floats from the scrape, large
  series. At least one mirror run with no-loss and one shadow run are written, rebuilt and
  compared byte for byte, reusing runs the live suite already makes rather than adding minutes.
  `internal/report` imports `internal/run`, so the check lives in an external test package
  (`run_test`) or in `cmd/understudy`, not in `package run`.
- **A real schema-11 `run.json`** is copied, trimmed, from a lab run into `internal/report`'s
  testdata and refused in a unit test. `results/` is git-ignored, so no test can rely on it.
- **Mutation rows** in a new `testdata/mutations/report-rebuild.tsv` (or the existing report
  list). They cover the reads from `r` in place of the binary, the strict decode, the schema
  check, the same/updated/written states, and the derived list. Each is killed.

### D6. Left to the builder

- Names of the new Go functions, and the exact refusal wording. The behaviour in D3-D4 is fixed;
  the words are not.
- **An audit of `internal/report`** for anything else it reads from outside `r`: package
  variables, constants of other packages, `time.Now`, the environment, defaults applied at render
  time. Each one that is a fact about the run moves into `run.json` (D1's way). Each one that is
  presentation stays, and is listed in the PR.
- Where the live golden check hooks into the existing live tests.

## Docs

- **README:**
  - the results table: `results.json` → `run.json`, `summary.md` → `report.md`;
  - the line at :11 stops listing `report` among what isn't built;
  - the Commands row stays.
- **STATUS.md:** `report` leaves the not-built list (:45), and a line says what it rebuilds and
  what it refuses.
- **`docs/comparison.md`:** wherever it mentions rebuilding reports.
- **`internal/run/result.go`:** the schema history line for 12.

## Review focus (inputs a user will meet that the goals imply)

1. **A results folder copied from another machine or time zone:** the rebuild is identical (G2).
2. **A folder whose `run` failed after `run.json`, with some CSVs missing:** `report` writes them
   (`written`).
3. **A folder from an older Understudy (schema 11)**, such as the lab's reference ladders: refused,
   saying why. Never a partial report.
4. **An aborted run's `run.json`** (signal, partial window): it rebuilds like any other.
5. **A shadow run, whose reader is the tail, and an observe run, which has a generator file and no
   replay:** `tunings.csv`'s client rows and generator rows rebuild from the file.
