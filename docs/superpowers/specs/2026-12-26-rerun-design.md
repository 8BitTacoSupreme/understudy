# `understudy rerun <dir>` (M6 slice 6.2): design

Status: design, 2026-12-26. Autonomous roadmap: the design is pre-approved (merge on green). The maintainer settled one question: rerun reads the results folder's `run.json`, and no `run.yaml` is written.

## Intent

The README promises `understudy rerun results/<run>/`: "Repeats a past run exactly, here or against another cluster" (README.md:180). The use is A/B work. The same recorded source window goes through the same test again:
- after a change to the target cluster (a tuning, a broker upgrade, more partitions);
- on another cluster in the config (`--cluster`), so two clusters are judged on identical data.

"Exactly" means the same records in the same order within each source partition, with the same jitter draws and the same configured events. The target's behaviour, and therefore the results, are free to differ. That difference is what the rerun is for.

## What exists (recon on main 7588c38)

- **`run.json` (schema 12) already holds every fact a rerun needs:**
  - the full loaded config with defaults applied (`config`);
  - `test_hash`, the run's `cluster` key and `cluster_hash`;
  - `replay.window_offsets`, as `{topic: {partition: {start, end}}}`, and `window_records`;
  - `routes`, `replay.source_cluster_id` and `replay.target_cluster_id`;
  - `keep_up.seed`, set when jitter is on;
  - each step's `multiple`, `refine` and realized `events`.
- **Not recorded:**
  - the split `Cluster.Brokers` list (`json:"-"`), although `clusters.<key>.bootstrap` is recorded after `${VAR}` expansion;
  - the config's own folder, needed for TLS file paths;
  - source topic IDs (`kadmin.go:86-91`).

  A rerun therefore takes its clusters from the current config file, which also carries the current `allowClusterIds` and production flags.
- **`replay.source_cluster`** already holds the resolved source key: the target's, when the source followed it.
- **Seams:**
  - The replay reader takes any `replay.Ranges`; mirror resolves them from the window's timestamps at `internal/run/replaymode.go:147`.
  - `run.Options.Seed` exists, and 0 means draw a seed (`internal/run/engine.go:47`); nothing sets it from the CLI today.
- **`Config.Hash`** covers the test. It leaves out `clusters`, `source.cluster`, `target.cluster`, `target.allowClusterIds`, `target.observeGroups`, `flink.rest`, `flink.tokenEnv`, `output`, and conditions that change no step (`internal/config/config.go:1116`).
- **A trap:** a `source.cluster` left empty follows the target (`config.go:1033`). So under `--cluster` the source would move to another cluster, where the recorded offsets mean nothing.

## Goals

- **G1.** `understudy rerun <dir>` repeats a mirror run's source window: the recorded offsets, not the timestamps, with the recorded seed and the recorded test. The result is a new results folder that says which run it repeats.
- **G2.** With `--cluster <key>`, the same window runs against another target cluster in the current config. The source stays the recorded source.
- **G3.** A rerun that can't be exact is refused before anything is sent, with a reason that names what changed. That covers:
  - the source no longer holding the offsets;
  - the source being a different cluster;
  - the test hashing differently;
  - a mode with no recorded window.
- **G4.** Every safety gate of `run` applies again, unchanged: preflight, the replay guard and `allowClusterIds`, the production-target confirmation, and the broker-loss confirmation.
- **G5.** The docs say what is built. The README's `run.yaml` row folds into `run.json`'s row, and `rerun` leaves STATUS's not-built list and `docs/comparison.md`'s planned cells.

## Non-goals

- **Repeating observe or shadow runs.** Observe's load comes from outside Understudy, and shadow reads a live tail with no recorded window. Both are refused (D3).
- **Repeating the step list.** The ladder adapts to results: refine steps, the stop after failures, catch-up's multiple. A rerun runs the same test on the same data, and its steps follow its own results (D7).
- **Comparing two runs.** No diff of results is built here; the two folders are read side by side as today. A comparison command is a follow-up.
- **A `run.yaml` file** (the maintainer's call).

## Anti-goals (a failure even if it runs)

- **The wrong data.** Sending anything other than the recorded records: other offsets, another source cluster, or a different jitter draw.
- **A gate that passes silently.** Skipping or weakening a gate because "it passed last time": a stored `confirmed_by` never carries over, and the production prompt asks again for the rerun's target key.
- **Changing the original folder.** The original results folder is never written to.

## Approaches

1. **Overlay the recorded test on the current config (chosen).** The current config file (`-c`, default `understudy.yaml`) supplies everything `Hash` leaves out: clusters and brokers, `target.allowClusterIds`, `target.observeGroups`, `flink.rest`, `flink.tokenEnv` and `output`. `run.json`'s config supplies everything `Hash` covers. The overlaid config must hash to the recorded `test_hash`, or the rerun is refused. This proves the overlay is complete and that this build reads the test the way the recording build did.
2. **Run the recorded config whole.** Its TLS file paths are relative to a folder that isn't recorded, and it would carry stale safety lists such as `allowClusterIds` and `production`. Rejected.
3. **A `run.yaml` the user passes to `run -c`.** This duplicates `run.json`, needs a YAML writer and new config fields for offsets and a seed, and two files can disagree. The maintainer chose against it.

## Design

**D1. Command.** `understudy rerun <dir> [-c understudy.yaml] [--cluster <key>] [--confirm broker-loss] [--confirm-target <key>]`.
- The flags are `run`'s. They may come before or after `<dir>`: Go's `flag` stops at the first positional argument, so the flags are parsed, the one positional taken, and the rest parsed again.
- Exactly one folder is required. Anything else is a usage error, exit 2.
- Exit codes are `run`'s: 0, 1, 2, and 3 when aborted.
- The usage line is "repeat a run's recorded window, here or on another cluster".

**D2. Input.** `<dir>/run.json` is read by `report`'s strict loader, exported from `internal/report` with the set of schemas the caller accepts and the caller's verb in its messages ("can't rebuild" or "can't rerun").
- `report` accepts schemas 12 and 13. A schema-12 file decodes into the schema-13 struct, because the new fields are omitempty, and it renders the bytes 6.1 wrote.
- `rerun` accepts schema 13 only, because it needs the source topic IDs (D5). Its refusal for older files reads "<n> predates schema 13, which first records the source topic IDs a rerun checks".
- `report`'s pre-12 message names 12 as a literal, no longer `ResultSchemaVersion` (this closes 6.1's F1).
- Folders from v0.5.0 (schema 11) and from 6.1 (schema 12) can't be rerun.

**D3. Which runs.** The run's mode must be mirror, and `replay.window_offsets` must be present and non-empty. Otherwise the rerun is refused:
- observe: "an observe run's load came from outside Understudy; there is nothing to repeat";
- shadow: "a shadow run read a live tail; it has no recorded window";
- a missing window: "run.json has no recorded window".

A run that aborted or failed after preflight can be rerun, because its window and test are recorded. There is one exception: when the recorded config has jitter on and `keep_up.seed` is absent, the rerun is refused, because the draws can't be repeated. This happens when a run stopped between preflight and keep-up, for example at the production prompt.

**D4. The overlay (Approach 1), and the clusters.**
- **The target** is `--cluster <key>`, or the recorded `cluster` key when `--cluster` is absent. The key must exist in the current config.
- **The source** is pinned to `replay.source_cluster`, the recorded resolved source key. It does not follow `--cluster`. The key must exist in the current config, or the rerun is refused naming it.
- **Loading.** The current config is loaded with `config.Load`, as `run` loads it, so its own fields must be valid. Then the overlay is applied, `source.cluster` is pinned, and `WithCluster(<target>)` is called. That surfaces the pinned clusters' unset variables and rechecks replay-into-source.
- **The test hash.** The overlaid config's `Hash()` must equal `test_hash`, or the rerun is refused ("the recorded test hashes to X with this build; the folder says Y"). A panic while hashing a hand-edited config becomes a refusal, as in `report`.
- **Read load moves.** When the original read and wrote one cluster (the recorded `replay.same_cluster`, under one key or two) and the rerun writes to another, it reports "the original read and wrote <was>; this rerun reads <src> and writes <tgt>, so the read load is no longer on the target"; under another key for that same cluster it reports that the reads are still load on the target. It is reported, not refused.
- **Partition counts.** When the target's partition counts differ from the recorded `routes`, the rerun reports it: records, keyed ones included, can then land on other target partitions than in the original. So "exactly" covers what is sent and its order within each source partition, not which target partition a record lands in.
- **A pinned broker.** If `tests.brokerLoss.broker` names a broker that isn't on the new target, preflight's broker-loss check fails, as it would for `run`. The id is part of the hash.
- **Live source check.** At preflight, the source cluster's live ID must equal `replay.source_cluster_id`, or the rerun is refused ("the recorded window belongs to cluster X; source <key> is cluster Y").
- **Cluster hash.** The target's `cluster_hash` may differ, and that is reported, not refused. It's how `--cluster` and a changed connection show up.

**D5. Offsets.** Mirror's preflight takes the recorded `window_offsets` through a new `Options` field, in place of resolving them from timestamps. Before anything is sent it checks:
- the recorded topic-partition set equals the source topics' partition set now;
- each source topic's ID equals the recorded one. Schema 13 records `replay.source_topic_ids` (`{topic: id}`) on every mirror run, so a recreated topic with the same name is refused;
- each non-empty recorded range lies within the partition's current log start and end. A range with start == end is never read, so it is exempt.

Otherwise the rerun is refused, naming the first topic and partition and what it no longer holds.
- The window's `from` and `to` stay as recorded, because send times are each record's timestamp minus `from`.
- `window_records` must equal the sum of the ranges. This is a consistency check on the file.
- Limit: compaction can remove records inside a range that is still in bounds, and that isn't detected. The rerun then sends what is still there, and its scheduled counts show the gap.
- With given ranges, the retention notes for the window's timestamps don't apply, so they're dropped.

**D6. Seed and timing.**
- `Options.Seed` is set to the recorded `keep_up.seed` when jitter is on; with no jitter it stays 0, as today.
- The rerun's timing is the recorded `warmup_seconds` and `step_seconds`, through `Options.Timing`. For a CLI run these equal the config's minutes. A run made with test timing reruns with that timing too, so pass counts and `loop: false`'s `PassBase` stay the same.
- The rerun's entry point takes caller `Options`, as `run`'s does, so live tests can drive it.
- Configured events come from the recorded config, and the new run records its own realized events.

**D7. Steps.** The rerun runs the recorded test's ladder from the start. Refine steps, the stop after failures, catch-up and broker-loss follow the rerun's own results. So `steps` may differ from the original when the target behaves differently. This is the honest meaning of "the same test on the same data" (ruling).

**D8. Gates.** `rerun` goes through `run`'s own path after the overlay. That covers:
- `Unsupported`, preflight, the replay guard and the target's `allowClusterIds`, which come from the current config;
- the no-loss target-still check;
- the production prompt for the rerun's target key;
- the broker-loss confirmation.

Nothing is skipped, and nothing confirmed earlier carries over.

**D9. Provenance and schema 13.** Schema 13 adds two fields:
- `rerun_of: {run_id, run_json_sha256}` on a rerun, omitempty. The hash is of the original `run.json`'s bytes.
- `replay.source_topic_ids` on every mirror run.

`report.md` gains one line under its header, only when `rerun_of` is set: "Rerun of `<run_id>`." The golden fixtures gain a schema-13 rerun case, and the history line is updated.

**D10. Run ID and folder.** The ID is the same `<UTC>-<name>-<cluster>` as any run. The folder goes under the current config's `output.dir`, as any run's does. The original is never written to.

## Tests (the known answers)

- **Unit, the overlay:**
  - A reflection test asserts that every field `Hash` covers comes from `run.json`, and every field it leaves out comes from the current config. It fails if a field is added to either side without a choice.
  - Its named exceptions: `source.cluster` is pinned from the record, `target.cluster` comes from `--cluster` or the record, and the `json:"-"` and unexported fields come from the current load.
  - A recorded config overlaid on a current config with other clusters hashes to the recorded `test_hash`.
  - A changed test field is refused with both hashes.
  - A hand-edited config that panics in `Hash` is refused.
- **Unit, refusals:**
  - observe, shadow and missing-window folders;
  - jitter on with no seed;
  - schemas 11 and 12;
  - an unknown `--cluster` key, and an unknown recorded source key;
  - two folders, and no folder.
- **Unit, report:** `report` still rebuilds every schema-12 golden fixture byte for byte, and renders the "Rerun of" line only for a rerun.
- **Unit, flags:** both orders, `rerun <dir> --cluster k` and `rerun --cluster k <dir>`.
- **Live, the lab known answer, ×3:**
  - Make a mirror run with jitter and a configured pause, then rerun its folder.
  - The rerun must have the same `test_hash`, `window_offsets`, `window_records`, `source_topic_ids`, `seed` and routes.
  - For every step both runs ran at the same multiple, each event's `records` must be equal. Those are deterministic.
  - The scheduled and sent totals must agree within 2 s × the window's rate × the multiple. Counts are bucketed by wall-clock second, and the replay's start has a sub-second phase.
  - The rerun's `rerun_of` must name the original, and its `run_json_sha256` must match.
- **Live, `--cluster`:**
  - Rerun against a second cluster key that points at the same lab broker under another name. The target key changes, the source stays pinned, and the read-load note is printed.
  - In a second case, the source key is missing from the current config, and the rerun is refused.
- **Live, refusals:** each is a copied `run.json` refused before any send:
  - recorded ranges moved past the log end;
  - an edited `source_cluster_id`;
  - an edited source topic ID.

## Docs

- **README:**
  - :11 drops `rerun` and `run.yaml` from the not-built sentence;
  - :98's rerun sentence states what is built: mirror runs, with the limits in D4 and D5;
  - :142's `run.yaml` row folds into `run.json`'s row ("…and the recorded window, topic IDs and seed `understudy rerun` repeats");
  - :180 is unchanged.
- **STATUS:** `rerun` leaves the not-built list, with its limits: mirror only, and schema 13.
- **`docs/comparison.md`:** :16 and :43 stop calling rerun planned.
- **`examples/understudy.yaml`:** no change.

## Left to the builder

- Where the overlay lives (a new `internal/rerun` package or `internal/run`).
- How preflight takes given ranges (an `Options` field, as `Seed` is).
- The exact refusal wordings, within the meanings above.
- The order of the D5 checks.

## Calls made after the builder check (the designer's, not the maintainer's)

- **B1.** The known answer asserts each event's `records` equal. The step totals are only held to a band, because the per-second buckets aren't deterministic.
- **B2.** Jitter on with no recorded seed is refused (D3).
- **B3.** A change in target partition counts is reported, not refused. "Exactly" covers what is sent, not the target partition a record lands in, keyed or not (D4).
- **B4.** A read load that moves off the target under `--cluster` is reported (D4).
- **B5.** Loading order: `Load` the current config, overlay, pin the source, then `WithCluster` (D4).
- **B6.** Schema 13 records source topic IDs and checks them. Compaction inside a range is a stated limit (D5).
- **B7.** Timing comes from the recorded seconds, and the entry point takes caller `Options` (D6).
- **B8.** A `brokerLoss.broker` missing on the new target fails as it does for `run` (D4).
- **B9.** The reflection test has named exceptions (Tests).
- **B10.** `report` accepts schemas 12 and 13, and `rerun` only 13. The loader takes the caller's schemas and verb (D2).
- **B11.** Empty ranges are exempt from the bounds check (D5).
- **B12.** A panic in `Hash` becomes a refusal (D4).
- **B13.** Brokers' bootstrap strings are recorded. Approach 2 loses on TLS paths and stale safety lists.
- **B14.** The rerun's folder goes under the current `output.dir` (D10).
