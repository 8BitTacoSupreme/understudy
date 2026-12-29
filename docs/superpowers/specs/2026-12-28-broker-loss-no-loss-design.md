# `understudy run broker-loss no-loss` without the ladder

Decided by the maintainer on 2026-12-28. It amends slice 6.3 (`2026-12-27-run-tests-design.md`: D2, D4 and one non-goal). A decision marked **call** is the controller's, with its cost if it is wrong. Code is cited at e26fdbb.

## Why

An operator who asks "do I lose records when a broker restarts?" names two tests, `broker-loss no-loss`. Today no-loss brings keep-up, so the operator first waits for a ladder of 20-minute steps that answers another question. Broker-loss already sends its own steady 1× and checks the cluster before it asks for the restart. No-loss can count that.

Success: on a 3-broker cluster, `understudy run broker-loss no-loss` replays 1×, asks for the restart, reports the recovery, and says whether a record was lost, with no ladder. The no-loss verdict says how little traffic that was.

## Goals

- Broker-loss and no-loss run without a ladder in `mirror` mode, by name or by the same flags in a file.
- No-loss's verdict line says what it covered, in every ending.
- The two docs lines the maintainer decided on (D9).

## Non-goals

- No-loss by itself, or any run with catch-up, without a ladder.
- Shadow mode without a ladder.
- New exit codes, `run.json` fields or schema (13 stays), a no-loss section in `report.md`, or new configuration.

## Anti-goals (failure even if it technically works)

- **A no-loss fail that Understudy caused** (D2).
- **A green no-loss line, or exit 0, when nothing was sent around a broker loss** (D3, D4).
- **A changed run with a ladder:** its tests, test hash, verdict text, exit code or report bytes. One exception: the `tests` row's wording (D5).

## Approaches

1. **Relax `WithTests` and `Unsupported`, and use the one path without a ladder (picked).** `mirror` already runs broker-loss without a ladder, then no-loss if it is on. No-loss reads nothing from the ladder: only the session's ledger, failed sends and offsets (`noloss.go:118`). The work is two conditions, one bug that they expose, and what no-loss says.
2. **A flag, such as `--no-ladder`.** The names already say which tests to run. A flag adds a second way to say it, and the default would still be the long wait. Rejected.
3. **No-loss with a short 1× step of its own.** Its traffic isn't the traffic around the restart, so it doesn't answer the question, and it needs a step of its own. Rejected.

## Design

### D1. The rule

| On, keep-up not asked for | `mirror` | `shadow` |
|---|---|---|
| broker-loss | no ladder, as today | refused, as today |
| **broker-loss, no-loss** | **no ladder** | by name: keep-up joins, as today; in a file: refused |
| no-loss | by name: keep-up joins; in a file: refused | the same |
| catch-up, with anything | by name: keep-up joins; in a file: refused | the same |

- `WithTests` turns keep-up on for catch-up, and for no-loss unless broker-loss is on and the mode is `mirror`. **Call:** it looks at the mode, because in shadow the same names work today and would be refused otherwise. Cost: none known.
- `Unsupported` allows keep-up off in `mirror` mode with broker-loss on and catch-up off, whatever no-loss is. In shadow the pair gets the shadow refusal, whose text stays.
- To get the ladder too, name it: `run keep-up broker-loss no-loss`.
- **Call:** a file with keep-up and catch-up off, broker-loss on and no `noLoss` block is refused today and now runs the pair, because no-loss defaults to on. Cost: someone who wanted broker-loss alone gets up to about 40 s of no-loss more, and D4's exit code.

### D2. The matcher isn't swept under no-loss (a bug this change would expose)

- `baselineHealth` calls `stepSweep(s.j, false)` (`brokerloss.go:575`), where `false` means "no-loss is off". With no-loss on, a record read or acked over a minute late is evicted, and its other half then counts as foreign or lost: a false `❌ No-loss failed`, exit 1. The call passes `*e.cfg.Tests.NoLoss.Enabled`, as keep-up's does (`replaymode.go:477`).
- `session.close` sweeps again when there was no ladder (`session.go:195`). After no-loss has counted, that can add a false "acked records were never read" note. It sweeps only when `r.NoLoss` is nil too.
- So broker-loss's own verdict can differ between the pair and broker-loss alone, for a record of the warmup that is read during the event: the pair counts its latency there, as a run with a ladder does.

### D3. What no-loss covers, and says

It covers every record acked in the run: broker-loss's one 1× step, from its warmup to one scrape interval after the event, at 1×, from the window's start.

**A clause in the brackets of its count says so,** in the pass, the fail and the inconclusive verdict alike. That line is on the terminal, at the top of `report.md` and in `run.json`, and it is what people paste. After a ladder it is unchanged. N is `bl.Sends.Acked`, the acks in the whole seconds of the event's window.

| Broker-loss | The clause after "`312400 checked`" or "`312400 acked`" |
|---|---|
| ran, N above 0 | ` at 1× traffic only, 2400 of them after broker 12 left` |
| ran, N is 0 | ` at 1× traffic only, none of them after broker 12 left` |
| `not run` | ` at 1× traffic only; broker-loss didn't run` |

When the run had failed sends, the clause ends `; 50 failed sends aren't counted` (the run's total). Otherwise "No records lost" can stand right under "50 sends failed during the event" with nothing to connect them.

**No-loss passes only when N is above 0.** In the last two rows it gets a first reason, so a pass becomes inconclusive: `no record was acked after broker 12 left` when N is 0, and `no broker loss was checked` for a `not run`. The two differ because broker-loss can have run and failed, one line above. A fail stays a fail: a record lost at plain 1× is worth reporting.

- `✅ No records lost, duplicated or out of order within a partition (312400 checked at 1× traffic only, 2400 of them after broker 12 left).`
- `⚠️ No-loss: no record was acked after broker 12 left. No record was found lost or out of order (1200 acked at 1× traffic only, none of them after broker 12 left).`
- `⚠️ No-loss: no broker loss was checked. No record was found lost or out of order (1200 acked at 1× traffic only; broker-loss didn't run).`
- `❌ No-loss failed: 3 lost, 0 duplicate or foreign, 0 out of order (312400 checked at 1× traffic only, 2400 of them after broker 12 left).`

**Call:** no-loss still runs after a `not run`, because the traffic was sent. Cost: about 40 s.

**Call:** the pass needs records after the leave, where a run with a ladder doesn't ask for them. Cost: a quiet topic, with nothing due during the event, can't pass this pair. That is the truth about it.

### D4. Exit codes

Without a ladder the question is what happens when a broker leaves. **Call:** a run without a ladder exits 1 when broker-loss is `not run`, as today, and also when no-loss was on and didn't pass. Cost: a script sees 1 for an unclear result, where a run with a ladder gives 0.

| Broker-loss's ending | No-loss | Exit |
|---|---|---|
| Preflight refuses, or the session doesn't open | doesn't run | 1 |
| `not run`: unhealthy at 1×, cluster not whole, declined, no answer, no broker left, load stopped | runs: inconclusive or a fail | 1 |
| `not run` before anything was sent (the group reset failed) | `⚠️ No-loss: nothing was acked, so nothing was checked.`, as today | 1 |
| pass, degraded, fail, inconclusive | runs | 0 when no-loss passes, else 1 |
| Stopped by a signal in broker-loss | doesn't run | 3 |
| Stopped by a signal in no-loss | `⚠️ No-loss: stopped by signal before the check finished.`, as today | 3 |

A broker-loss that ran and failed still exits 0 by itself (6.3).

### D5. Preflight

The pair gets the checks of broker-loss alone, because without broker-loss nothing is sent: one broker or Confluent Cloud, a missing judged metric, and a judged minute with no records are fails. No-loss adds its check that the target holds still. **Call:** by name, such a target got a ladder and a no-loss verdict from the same command until now. Cost: there the operator has to name `no-loss` without broker-loss, and the refusal says so.

Three texts say "alone" or "the only test on" where they mean "without a ladder". One text serves both cases:

- `brokerloss.go:55`: `keep-up is off, so only broker-loss would send traffic, and a run can't do it: ` + the reason. With no-loss on it ends `; to check no-loss there, on a run, name it without broker-loss: keep-up's ladder comes with it` ("on a run", because `preflight` and `rerun` print it too and take no test names).
- `engine.go:405`: `%s doesn't export %s: without keep-up, broker-loss checks the cluster by them before it asks for the restart (…)`, the rest unchanged.
- `replaymode.go:214`: `the window is %s long, and without keep-up broker-loss replays it from its start: only its first %s is certain …`, the rest unchanged.

The `tests` row reads `tests on: broker-loss, no-loss`. When keep-up wasn't named, it gives one reason: `; keep-up wasn't named, but catch-up needs its ladder` when catch-up is on, else `; keep-up wasn't named, but no-loss needs its ladder`. Today's "catch-up and no-loss need its ladder" would be false in mirror mode with broker-loss on. **Call:** one reason is always true and needs no mode. Cost: `run catch-up no-loss` names one of its two reasons.

### D6. The run's note

`replaymode.go:420` starts "Broker-loss was the only test on". For every run without a ladder it now starts:

`There was no keep-up ladder: Understudy replayed the window at 1× its recorded rate, from its start and looped, until broker-loss was over.`

The rest stays.

### D7. Refusal, help and `validate`

- `Unsupported`: `tests.keepUp: disabled, and its ladder can be left out only in mirror mode, for broker-loss by itself or with no-loss (no-loss by itself has no traffic to check; catch-up builds its backlog at the ladder's highest passing multiple): ` and then the way out. In mirror mode: `set enabled: true, or turn catch-up off (it is on by default) and broker-loss on`. In the other modes: `name keep-up too, or, with no test named, set enabled: true`, as the shadow refusal ends.
- `run -h`: `… whatever the file enables. Catch-up and no-loss bring keep-up with them. The exception, in mirror mode, is broker-loss and no-loss named together, without catch-up: no-loss then checks only broker-loss's 1× traffic. Name keep-up too to get the ladder.`
- `validate`'s plan: `broker-loss and no-loss at 1×, after 3 min warmup`, exit 0. It joins the names that are on, so broker-loss alone reads `broker-loss at 1×, after 3 min warmup`. A file that `run` refuses still reads `keep-up off`, exit 1.

### D8. Report, rerun, schema

- `report.md` says of the leadership's return "and no-loss runs through that" (`markdown.go:684`). Without a ladder no-loss ends one scrape interval after the event, so the words are left out when there is no `keep_up`. Reports of runs with a ladder keep their bytes.
- A rerun repeats the recorded flags. A pair recorded before this change has keep-up on, and its rerun runs the ladder, as it did.
- No schema bump. v0.5.0 has no named tests and refuses every file with keep-up off, so no released run or hash changes.

### D9. Docs

- **`README.md:110`** (the v0.5.0 line under it stays): `# 2. Answer the wizard's questions: it finds your topics and their peak, and writes understudy.yaml`
- **`examples/understudy.yaml:1`:** `# An annotated example. Some settings aren't built yet: understudy validate names them.`
- README:24: `in mirror mode preflight refuses` both `run broker-loss` and `run broker-loss no-loss` there: "a run of it alone" becomes "a run of it without keep-up".
- README:57: shadow mode's "but not broker-loss alone: there it needs keep-up" becomes "but broker-loss always needs keep-up there".
- README:132: `In mirror mode, broker-loss named alone or with no-loss has no keep-up ladder before it.` It says that broker-loss replays at 1× until it is over, and asks for the restart after keep-up's warmup plus a minute, if that minute passed. At the end: `No-loss then checks only this 1× traffic, and passes only if records were acked after the broker left. Its verdict line gives both counts. Name keep-up too to check the ladder's traffic.`
- README:163: "broker-loss on its own" becomes "broker-loss without keep-up", and "unless it is the only test" becomes "unless keep-up is off".
- README:180 and STATUS:25: `Catch-up and no-loss bring keep-up with them, except no-loss named with broker-loss in mirror mode`.
- STATUS:23: "Alone" becomes "Without a ladder" where the pair behaves the same, with both commands named once. The exit rule is D4's. The one-broker clause there and STATUS:66 say "broker-loss without keep-up".
- STATUS:24: "After the ladder, catch-up and broker-loss" becomes "After the other tests". It gets D3's rule in one sentence, and says that no-loss ends soon after the last ISR is full, so that it doesn't cover the leaders' later move back to the restarted broker. That is so after a ladder too, where the report still says otherwise (`markdown.go:684`): a follow-up, because this change keeps those reports' bytes.
- One "Amended 2026-12-28" line under the titles of the 6.3 spec (this change) and the init spec (its two wording questions are answered). `lab/README.md:78` gets the new count and time.

## Known limits

- No-loss sees 1× only, from the window's start. On a window longer than the warmup and the minute, a later peak may never be sent; preflight warns.
- N counts acks in whole seconds, so it can be up to about 2 s of traffic low. A run whose load stops within a second of the leave can say "none of them" when a few were.
- Traffic stops one scrape interval after the last full ISR. Leadership usually moves back to the restarted broker later, and no-loss doesn't cover that.
- `source.conditions` don't apply without a ladder, and nothing says so in the run. That is so for broker-loss alone too, but the named pair had them until now.
- A broker that never returns with sends stuck holds the run until Ctrl-C, and no-loss then doesn't run, as today.
- A signal soon after the leave still lists the reasons "never returned within 240 s" and "ISR still short", as today.
- An older build of main refuses to rerun a new pair folder.

## Tests

Each unit test is seen failing first, then its mutant is KILLED.

| Unit test | Mutant |
|---|---|
| `WithTests`: the pair in mirror; the pair in shadow; no-loss alone; all but keep-up | the old rule; no mode condition; no-loss dropped; catch-up dropped |
| `Unsupported`: the pair allowed in mirror, refused in shadow; no-loss alone and catch-up with the pair refused | `!NoLoss` put back; no mode condition; broker-loss not required; `!CatchUp` dropped |
| **Baseline sweep, no-loss on:** a record read, and one acked, over a minute late still match | `brokerloss.go:575` back to `false` |
| `session.close` after no-loss doesn't sweep; after a signal in broker-loss it does | either condition dropped |
| Verdict: pass, fail and inconclusive, each after a ladder and in each of D3's three rows, with and without failed sends | the clause dropped from each; two rows swapped; the reason dropped; the clause after a ladder; the failed sends dropped |
| Order through `mirror`: no-loss once, after broker-loss; also after a `not run`; not after a signal | each condition dropped |
| Exit codes without a ladder: `not run`; no-loss inconclusive; no-loss fail; both pass. With a ladder: no-loss inconclusive is 0 | each condition dropped |
| `report.md`: "and no-loss runs through that" with a ladder, not without | the condition dropped |
| `tests` row, note, three preflight texts, help, `validate`'s plan | text and condition mutants, as the rows there today |
| The pair's "Reproduce" line; a rerun of a pair with jitter in its file | keep-up hard-coded; a seed required without keep-up |

- **A trap:** `TestTestsDetail` and `TestWithTests` are blind to the mode as they are: one has no mode, the other only mirror files.
- **Mutation rows:** `run-tests.tsv:38` and `:242` test the old rule and are inverted. At least 27, 28, 39, 40, 61, 62, 101, 102, 147, 153, 202, 221 and 241, and `config.tsv:109`, are checked and repointed, none dropped. `make mutation-targets` ends green.
- **Live, 3-broker lab (`make it-lab3`):**
  1. **The proof, one real restart:** the pair, with broker-2 stopped and started. No keep-up; broker 12 left, returned, ISR full; no-loss passes with acked equal to read, records after the leave, no failed send; the report rebuilds byte for byte.
  2. **The control, the same run made to fail:** while broker-2 is down, a plain client writes one record to a `replayAs` topic. No-loss has to fail with `0 lost, 1 duplicate or foreign`. It shows that no-loss counts through the restart and can go red. It doesn't show that a lost record is caught: no live test makes one, and unit tests cover that count.
  3. The pair as a row in the existing preflight test (an exporter without a judged metric): refused. No restart.
- **The built binary:** `run broker-loss no-loss --confirm broker-loss -c lab/m4-brokerloss.yaml` with a real restart (exit 0, with the clause), then `rerun` of its folder with nobody restarting anything: it ends `not run` after 5 minutes, no-loss says that no broker loss was checked, exit 1.
- **Regression:** `validate` prints the same test hash as main for each file in `lab/`. **Call:** no keep-up A/B, as long as the diff leaves the ladder's own code (`keepUp`, `analyzeStep`, `judge`, `internal/replay`) alone. Cost: a slowdown there would go unseen.

## Left to the builder

- The seam for no-loss in `mirror`, beside `openSession`'s, and where the clause is built. It has to be in the text before `noLoss` logs its verdict, so that the progress line and the final line are the same. `noloss_integration_test.go:141` and `:182` call `noLoss` too: check with `go vet -tags integration ./...`.
- New names for `Alone`, `alone` and `brokerLossAloneNote`. No name or comment may say "alone" or "only test" where it means "no ladder".
- `TestMarkdownBrokerLossNoLossClause` names the pair on a run with a keep-up section, which can't happen any more: name keep-up there too.
