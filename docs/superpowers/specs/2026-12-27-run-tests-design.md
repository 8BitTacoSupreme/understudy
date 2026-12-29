# `understudy run [test…]` (M6 slice 6.3)

Amended 2026-12-28 (`2026-12-28-broker-loss-no-loss-design.md`): in `mirror` mode, broker-loss with no-loss runs without the ladder too. That changes D2, D4 and a non-goal here.

## Intent

The README promises `understudy run [test…]`: "Runs all tests, or the ones named". Today any name is a usage error. An operator wants to run one test without editing the config, above all a broker restart without first sitting through a keep-up ladder.

Success: `understudy run broker-loss` on a 3-broker cluster replays a steady 1×, checks that the cluster is healthy at 1×, asks for the restart, and reports it, with no ladder.

## What exists (recon on main 052704d)

- Each test has `tests.<test>.enabled`. Keep-up, catch-up and no-loss default to true, broker-loss to false. `Hash()` covers all four flags.
- `run`, `preflight` and `validate` share `loadConfig`, which refuses any positional with exit 2. Flags after a positional are never parsed. `rerun` has a loop that parses them.
- `Unsupported()` refuses a config with keep-up off, whatever else is on.
- The engine's order is fixed: keep-up, catch-up, broker-loss, no-loss. Catch-up needs keep-up's highest passed multiple. No-loss judges everything the session sent.
- Broker-loss already runs its own 1× step and takes its own one-minute baseline. The only keep-up result it reads is `CapacityLow`, as its gate. The gate's reason: don't restart a broker under a cluster that already fails at 1×.
- `rerun` copies the recorded test, its `enabled` flags included.

## Goals

- `understudy run [test…]` takes `keep-up`, `catch-up`, `no-loss` and `broker-loss`, before or after the flags.
- A named test that needs keep-up's ladder pulls it in, and the run says so.
- `run broker-loss` runs alone at a steady 1×.
- `report` and `rerun` work on a run of named tests.

## Non-goals

- Names on `preflight`, `validate` or `rerun`.
- `run broker-loss no-loss` without a ladder. The roadmap rules that no-loss pulls keep-up in.
- New exit codes for a broker-loss or catch-up that ran and failed.
- Broker-loss alone in shadow mode. The tail publishes its lag samples only when a step ends, so the health check can't judge it mid-step.
- A new `run.json` field or schema.
- Broker-loss alone on a target without the broker metrics keep-up needs.

## Anti-goals (failure even if it technically works)

- **Asking the operator to restart a broker** when the cluster isn't healthy at 1×, or when no load is running.
- **A run that measured nothing and looks like a success.**
- **A plain `understudy run` that changes** what it runs, its test hash, or its verdicts. Five deliberate exceptions: D5's refusal, D7's exit code, D4's watch on the load, a `not run` that names a broker that left while nobody had confirmed, and Ctrl-C while the run waits on stuck sends, which now ends it as aborted (exit 3).
- **A "Reproduce" line that runs a different test.**

## Approaches

1. **Names set the four `enabled` flags on the loaded config (picked).** The hash, `run.json`, `Unsupported()`, preflight and `rerun` already read those flags, so they follow. Cost: a named run's hash differs from the one `validate` prints for the file. That is right, because it is a different test.
2. **A separate selection in `run.Options`.** Every reader of the flags would need a second rule, a partial run would share the full run's hash, and a rerun would run every test. Rejected.
3. **A new `tests` list in `run.json`, schema 14.** It could tell "named" from "in the file", which nothing needs. It costs a schema bump and another set of golden folders. Rejected.

## Design

Every decision here is the controller's call under the roadmap's standing approval, except where the roadmap is named.

### D1. The names

- The names are the README's: `keep-up`, `catch-up`, `no-loss`, `broker-loss`. They are a set: order and repeats don't matter.
- Names go before or after the flags. `run` and `rerun` share one parsing helper. `--confirm` still takes a value, so `run --confirm broker-loss` names no test.
- An unknown name exits 2 before the config file is read, and the message lists the four names.
- `preflight` and `validate` still refuse a positional with exit 2. The message says that tests are named on `run`.
- `run -h` prints a usage line with `[test…]`, one line on what naming does, then the flags.

### D2. The selection

- `config.WithTests(names)`, beside `WithCluster`, sets all four flags: on for the named tests, off for the rest. Catch-up and no-loss turn keep-up on (roadmap). With no names it isn't called, and the file's flags stand, as today.
- **A name wins over `enabled: false` in the file.** Broker-loss is off by default, and after `Load` a default can't be told from an explicit false. Cost: a test someone turned off runs when it is named. Broker-loss still asks first.
- **Checks that depend on a flag live in `Unsupported()`,** which every run passes with its final config. Catch-up's `members: 0` rule moves there from `Load`, so no selection skips it, and `run broker-loss` works on a file with `members: 0`. Observe mode stays exempt. Cost: `validate` calls such a file valid but not runnable.
- **`Unsupported()` allows keep-up off only** in `mirror` mode, with broker-loss on and catch-up and no-loss off. In shadow mode the refusal says to name keep-up too. This is a narrow exception to the roadmap's out-of-scope list, needed by its own 6.3 row. A file that sets the same flags runs the same way.
- The refusals' "(set enabled: false)" becomes advice that also fits a named test.

### D3. What the run says

- When tests are named, preflight has one check row, `tests`, status pass. Its text starts `tests on: ` and lists the tests that are on, which isn't a promise that each will run (a cluster of one broker gets no broker-loss). It also says which named test pulled keep-up in. A preflight row is printed, stored in `run.json` and shown in `report.md` with no new field.

### D4. Broker-loss alone

- **No ladder.** `r.KeepUp` is nil, as the other tests are nil when they are off.
- **The health check before the prompt.** After the baseline minute, the run waits for that minute's last scrape, then judges the minute with keep-up's whole verdict chain: `stepVerdict` over the step's error, the group reset's error and `judge`. Anything but a pass ends broker-loss as `not run`, with the first reason, and the operator is not asked. A failed group reset ends it before the baseline. This replaces the gate, for this case only.
  - The verdict says that the cluster didn't pass the check at 1× only when the minute failed. For a minute that can't be judged, it says that the check couldn't judge the cluster.
  - **Then one read of the cluster's metadata, right before the prompt,** also when the restart was confirmed ahead. The scrape that the minute was judged by is seconds old by then, and with a broker already out a restart takes a second one down. A broker that preflight listed and that is missing, a partition with a short ISR, or no good read in 5 s ends broker-loss as `not run`, and nobody is asked. After a ladder the request still goes up without this read, as before. An ISR that goes short while the prompt stands changes nothing, because it can be the operator's restart starting.
  - A signal ends the scrape wait at once, and the run checks for one again right before it asks.
  - Cost: a noisy minute, or a target without the broker metrics, gives `not run` after the warmup and a minute.
  - The build measures how often a healthy lab gives a false `not run`: 5 baselines at product timing (a 60 s minute) on the 3-broker lab, as soon as the check exists. More than one false `not run` stops the slice for a new ruling; the judge isn't loosened to pass. The PR states the count, not a rate: 0 of 5 still fits a true rate of up to 45%.
- **The load is watched from the health check until a broker leaves,** with a ladder or without. If the 1× step ends first, the run withdraws the prompt, tells the operator not to restart anything, and ends as `not run` with the step's error. Today nothing reads the step's end until broker-loss is over, so an operator can be asked to restart a broker with no load running; a probe showed it 18 s after the last send. One path for both cases, in its own commit. A step that ends after the leave stays inconclusive, as today.
- **The baseline minute is the run's measured window.** Its times, end-to-end latency, brokers, nodes, observed groups and reconciliation go on the Result, so `report.md`'s tables and the CSVs describe something real.
- **A session that doesn't open** leaves a `not run` broker-loss with the reason, so the report still says what the run was for.
- **Preflight.**
  - `source.conditions` checks are skipped: conditions shape keep-up's steps only.
  - The ladder's window-length check doesn't apply. Instead, preflight warns when the window is longer than the warmup plus the baseline minute, and names the part that is certain to be replayed. A step starts at the window's start, so on a long window the peak may never be sent.
  - The judged minute is always the same recorded minute, the one after the warmup. Preflight counts its records in the looped window: none is a fail, because every try would end `not run`. Otherwise the row gives that minute's rate beside the window's average.
  - A missing request-handler idle, under-replicated partitions or ISR shrinks on any broker is a fail, not a warn, because the health check can't pass without them.
  - A target that can't do broker-loss (one broker, or Confluent Cloud) is a fail, not a warn, because nothing else would run.
- **The matcher** is swept at the baseline's end and when the session closes, only when keep-up is off. No-loss is off then, and another writer could otherwise grow it for the whole run.
- **Exit code.** When broker-loss was the only test and it ends `not run`, the run exits 1, because nothing was measured. A broker-loss that ran and failed still exits 0, as today.
- **Notes** about steps and the ladder are printed only with a ladder. Broker-loss alone has its own sentence on how the load was made.

### D5. `--confirm broker-loss` when broker-loss won't run

`run` refuses it with exit 2, and the message says to name broker-loss too, or, with no test named, to enable it in the file. Today the flag is silently ignored, and with names that is an easy slip: hours of ladder and no broker-loss. `rerun` is unchanged. Cost: a script that always passes the flag has to drop it.

### D6. The report and the rerun

- **`report.md`** renders broker-loss without a keep-up section. The "Reproduce" line lists the tests that were on: `understudy run broker-loss -c … --cluster …`. That command gives the same flags, and the same test hash while the file and its environment variables are unchanged. A rerun's line keeps its form, with no names. A config whose flags are absent keeps today's line, so the golden folders keep their bytes. Cost: real folders from earlier builds rebuild with `report.md` as `updated`.
- **`rerun`** repeats a broker-loss-only run. `Prepare` asks for a jitter seed only when the recorded keep-up was on, and an absent flag counts as on. It still asks for the broker-loss confirmation again.

### D7. A failed session exits 1 (its own commit)

A run whose session can't open has status `failed` and exits 0, in every mode; a probe through the CLI showed it. Status `failed` now exits 1. That includes observe mode's lag sampler failing. When a signal arrives while the session opens, the run is `aborted` and exits 3, not `failed`. This predates the slice, but a broker-loss-only run makes it easy to meet.

### D8. Docs

- README: the banner, the metrics section, the command row and the `--confirm` text. `run` with no names runs the tests the file enables, which leaves broker-loss off unless the file turns it on, so "Runs all tests" is corrected.
- STATUS: the broker-loss and command bullets, and the not-built list.
- The schema's `tests` description, with the Go comment in step.

## Tests and proofs

- **Unit:** a table of names to flags; names before, after and between flags; an unknown name; the hash changes with each flag; each `Unsupported()` case; broker-loss alone through `mirror` with no nil dereference; the health check's pass, fail, inconclusive, failed-reset, dead-step and signal outcomes, each showing whether the prompt was reached; a step that dies while the prompt is up, with a ladder and without; a refused group join and a signal during it; the report and the "Reproduce" line; `Prepare` with jitter and no ladder; plain `run` unchanged.
- **Moved on purpose:** `TestRunPassesConfirmBrokerLoss` gets a file with broker-loss on, `TestUsageErrors` an unknown name, and the two `TestLoadRejects` cases for `members: 0` follow the rule.
- **Mutation:** every new or changed row KILLED. Rows on lines this slice moves are repointed, not dropped.
- **Live, 3-broker lab (`TestLab3…`, under `make it-lab3`):** broker-loss alone, with a broker really stopped and started, three times. The run has no keep-up, reaches full ISR, and its report rebuilds byte for byte. A second case: a baseline that can't pass (a producer quota) ends `not run`, and the operator hook is never called.
- **The built binary, end to end:** `understudy run broker-loss --confirm broker-loss` on the 3-broker lab, then `rerun` of its folder. Then `understudy run catch-up` with `lab/m4-catchup.yaml` on the all-in-one lab says that keep-up was pulled in.
- **Regression:** the keep-up A/B, because `internal/run` changes. A plain run's `test_hash` for `lab/m2-keepup.yaml` equals main's for the same window.

## Known limits

- Broker-loss alone replays only the start of a window longer than its step.
- It needs the broker metrics that keep-up needs.
- Broker-loss alone doesn't run in shadow mode; name keep-up too.
- The config file must still load as a whole. Conditions that don't fit keep-up's steps are refused even for `run broker-loss`.
- Between the two sweeps, about 14 minutes at the defaults, another writer on the topics can grow the matcher.
- A broker-loss that ran and failed still exits 0, as today.
- An untagged build of main from between 6.1 and this slice rebuilds a broker-loss-only folder without its broker-loss section.
