# Contention Evidence Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** When a keep-up step is held back by something other than the cluster's capacity, the report says what: the load on Understudy's own host, or a client quota on the cluster.

**Architecture:** Host samples (this process's CPU time, the host's 1-minute load average) ride on the existing 5 s scrape ticks and are cut to each step's window like the broker and node series. Broker throttle time comes from a franz-go `HookBrokerThrottle` on the producer, kept per second in `replay.Stats` like sends and acks. Preflight reads the target cluster's client quotas once with kadm and warns when any applies to Understudy's clients. Host evidence never changes a verdict; it is cited in the "Understudy itself may be the limit" reason. Throttling changes the wording, and in one case the status (see Decision D1).

**Tech Stack:** Go 1.26, franz-go v1.22.3 (`kgo.HookBrokerThrottle`), kadm v1.20.0 (`DescribeClientQuotas`), golang.org/x/sys v0.48.0 (`unix.SysctlRaw`, darwin only), `syscall.Getrusage`.

**Spec:** no separate document. The three items agreed on 2026-12-14, verbatim:
- A. "Host load and Understudy's own CPU per step, in the 'may be the limit' reason and the report."
- B. "Preflight quota lookup: check `understudy-replay`, the run's SASL user and the defaults, and warn if any quota is set."
- C. "Throttle time per step through `kgo.HookBrokerThrottle`, so a quota step says 'throttled' instead of blaming the cluster."

Evidence behind them: `HANDOFF.md`, "Ultrareview of PR #3", the gates and shared-quota bullets.

## Global Constraints

- Platforms: `linux/s390x linux/amd64 linux/arm64 darwin/arm64 darwin/amd64` (Makefile `TARGETS`), `CGO_ENABLED=0`. `make cross` must build all five.
- Understudy never changes a cluster: preflight only *reads* quotas (`DescribeClientQuotas`); nothing alters one.
- `run.json`: `ResultSchemaVersion` goes 4 → 5 once (Task 2), and its comment names every field this plan adds.
- A missing value is an empty cell, never 0, in markdown and CSV (`TestMarkdownNeverTurnsMissingIntoZero`, `TestSummaryCSVLeavesMissingCellsEmpty`).
- New `steps.csv` columns are appended after the existing ones, never inserted: `host_load1, understudy_cores, cpus` (Task 2), then `throttled_ms` (Task 4).
- Reason text matches the judge's style: lowercase start, no trailing period, numbers formatted as below.
- Repo rules: test first, red for the right reason; each new or changed test gets mutation rows in `testdata/mutations/<file>.tsv`, run with `bash scripts/mutate.sh <tsv>`, all KILLED. No sed, awk or redirection edits to tracked files. `make check` green; `make it-aio` green on a quiet lab (check `kafka-configs --describe --entity-type clients` is empty first). Commit and push only on Jeremy's word.

## Decisions

- **D1 (Jeremy to confirm): a quota-throttled step that fell behind fails.** Today a step that fell behind with a healthy cluster and fast acks is inconclusive ("Understudy itself may be the limit"). If brokers throttled Understudy in that window, the cluster held Understudy back (a client quota, or on some managed services a cluster-wide throughput limit), so the step **fails** with a throttle reason. The reason names both causes because Understudy can't tell them apart from `throttle_time_ms` (Jeremy, 2026-12-14: "use softer wording"). Capacity then brackets the quota, which is what `TestLiveKeepUpBracketsABrokerQuota` already expects (`[2, 3)`). The alternative is inconclusive, which would make capacity read as unbounded under a quota.
- **D2: host evidence never changes a status.** It appears only in the "may be the limit" reason, in `run.json` and in the report.
- **D3: host samples ride on scrape ticks** (`config.ScrapeInterval` = 5 s), so a 20 s step has about 4 samples and a 1 min step about 12. No new goroutine.
- **D4: the quota check covers both target-cluster clients:** `understudy-replay` (keys `producer_byte_rate`, `request_percentage`) and `understudy-observer` (`consumer_byte_rate`, `request_percentage`). A consumer quota on the observer would inflate E2E silently, and it costs nothing extra to check.

## Out of Scope (decide later)

- Quotas on the source cluster's reader (`understudy-replay-reader`): fetch throttling there would read as "Understudy itself may be the limit". Same check, other cluster.
- Letting host load change a verdict, for example making an E2E fail on an overloaded host inconclusive.
- Host samples in observe mode (`engine.go:390` ticks).

## Review Focus

1. **Understudy in a container or LPAR guest:** the load average is the host's, and `runtime.NumCPU()` may not be the container's share. The reason must say "its host's" and name the CPU count, so a reader can judge. Pinned by the exact `hostEvidence` strings in Task 2.
2. **A step with fewer than two samples** (a scrape stall, a very short step): cores unknown with a why, no panic, an empty cell, not 0. Task 2: `TestHostWindow` "one sample", plus the report's missing-cell tests.
3. **A principal Understudy can't name** (OAUTHBEARER, GSSAPI or mTLS: no SASL username): a named-user quota can't be matched, so only default-user quotas count, and the pass text must not claim "as user X". Task 3: `TestQuotasFor` "named user, no SASL user" and the pass-detail case.
4. **A cluster that refuses `DescribeClientQuotas`** (no DESCRIBE_CONFIGS ACL, or a broker older than 2.6): the run continues with a warn. Task 3: `TestCheckQuotas` error case.
5. **A short throttle in a step that kept up:** status stays pass, no reason, `throttled_ms` recorded. Task 4: `TestJudgeStep` "throttled but kept up".

---

### Task 1: Read this process's CPU and the host's load average

**Files:**
- Create: `internal/hostload/hostload.go` (Sample, Read, both parsers, CPU via getrusage)
- Create: `internal/hostload/load_linux.go` (`//go:build linux`: `readLoad1` reads `/proc/loadavg`)
- Create: `internal/hostload/load_darwin.go` (`//go:build darwin`: `readLoad1` uses `unix.SysctlRaw("vm.loadavg")`)
- Create: `internal/hostload/hostload_test.go`, `internal/hostload/load_darwin_test.go` (`//go:build darwin`)
- Modify: `go.mod` (golang.org/x/sys becomes direct; `go mod tidy`)
- Create: `testdata/mutations/hostload.tsv`

**Interfaces:**
- Produces:
  ```go
  package hostload
  type Sample struct {
      At      time.Time
      CPU     time.Duration // this process's user + system time so far (getrusage RUSAGE_SELF)
      Load1   float64       // the host's 1-minute load average
      LoadErr string        // why Load1 is unknown; "" when known
  }
  func Read() Sample                                // At = time.Now()
  func parseProcLoadavg(s string) (float64, error)  // first field of /proc/loadavg
  func parseDarwinLoadavg(b []byte) (float64, error) // struct loadavg, 64-bit darwin
  func readLoad1() (float64, error)                 // per-OS file
  ```
- Darwin layout (64-bit): `uint32 ldavg[3]` at offsets 0, 4, 8 (little-endian), 4 bytes of padding, `int64 fscale` at 16; 24 bytes. `load1 = ldavg[0] / fscale`. An error if `len(b) < 24` or `fscale == 0`.

- [ ] **Step 1: Write the failing tests** in `hostload_test.go`:
  - `TestParseProcLoadavg`: `"0.52 0.58 0.59 1/389 12345\n"` → `0.52`; `""` → error; `"abc 1 2"` → error.
  - `TestParseDarwinLoadavg`: 24 bytes with `ldavg[0]=25600`, `ldavg[1]=1`, `ldavg[2]=2`, `fscale=2048` → `12.5`; 23 bytes → error; `fscale=0` → error.
  - `TestReadCountsThisProcessesCPU`: `a := Read()`; busy-loop until 100 ms of wall time pass; `b := Read()`; want `b.CPU-a.CPU >= 50*time.Millisecond`, `b.LoadErr == ""`, `b.Load1 >= 0`.
  - In `load_darwin_test.go`, `TestLoad1MatchesSysctl`: run `/usr/sbin/sysctl -n vm.loadavg` (output like `{ 2.10 2.30 2.40 }`), take its first number, and want `|readLoad1() - it| < 0.5`. This catches a wrong struct layout on a real Mac.
- [ ] **Step 2: Run** `go test ./internal/hostload/ -v`. Expected: build failure naming the undefined `Read`, `parseProcLoadavg` and `parseDarwinLoadavg`. Then add stubs that return zero values, run again, and expect the assertions to fail (red for the right reason).
- [ ] **Step 3: Implement.** `CPU` = `Utime + Stime` from `syscall.Getrusage(syscall.RUSAGE_SELF, &ru)`, via `time.Duration(tv.Nano())`. A `readLoad1` error goes into `LoadErr`.
- [ ] **Step 4: Run** `go test ./internal/hostload/ -v` (PASS, counted > 0). Then run `GOOS=linux GOARCH=s390x go vet ./internal/hostload/` and `make cross`: all five targets build.
- [ ] **Step 5: Mutation rows** in `hostload.tsv`: index `ldavg[1]` for `ldavg[0]`; drop the `/ fscale`; drop `Stime`; return `0, nil` from `parseProcLoadavg`; drop the `len(b) < 24` guard. Run `bash scripts/mutate.sh testdata/mutations/hostload.tsv`: every row KILLED.
- [ ] **Step 6: Commit** (on Jeremy's word): `Hostload: this process's CPU time and the host's load average`.

### Task 2: Per-step host evidence in the verdict and the report

**Files:**
- Modify: `internal/window/window.go` (add `HostWindow`, `Host`), `internal/window/window_test.go`
- Modify: `internal/run/result.go` (`tick.Host`; `ResultSchemaVersion = 5` and its comment)
- Modify: `internal/run/replaymode.go` (`startScraper` tick: `Host: hostload.Read()`; `analyzeStep`: `st.Host = window.Host(...)`)
- Modify: `internal/run/keepup.go` (`Step.Host`; `hostEvidence`; the "may be the limit" reason)
- Modify: `internal/run/keepup_test.go`, `internal/run/analyze_test.go`
- Modify: `internal/report/markdown.go:255-271` (column), `internal/report/report.go` `steps()` (CSV columns), `internal/report/report_test.go`
- Modify: `README.md` (the keep-up bullet in "Status", just above the no-loss bullet at line 169; mention the new steps.csv columns where steps.csv is described)
- Modify: `testdata/mutations/keepup.tsv`, `testdata/mutations/window.tsv`, `testdata/mutations/run-report.tsv`

**Interfaces:**
- Consumes: `hostload.Sample`, `hostload.Read()` (Task 1).
- Produces:
  ```go
  // package window
  type HostWindow struct {
      Load1 Value `json:"load1"`            // mean 1-minute load average over the window's samples
      Cores Value `json:"understudy_cores"` // Understudy's CPU time / wall time, first to last sample
      CPUs  int   `json:"cpus"`             // runtime.NumCPU()
  }
  func Host(samples []hostload.Sample, cpus int) HostWindow
  // package run
  // tick gains: Host hostload.Sample
  // Step gains: Host window.HostWindow `json:"host"`
  func hostEvidence(h window.HostWindow) string
  ```
- `Host` rules: `Cores` needs at least 2 samples (`Why: "fewer than two samples in the window"`) and is `(last.CPU-first.CPU) / (last.At-first.At)` in seconds/seconds. `Load1` is the mean over samples with `LoadErr == ""`; if there are none, `Why` = the first sample's `LoadErr`, or `"no samples in the window"` when there are no samples.
- `hostEvidence` exact text (`%.1f` throughout):
  - both known: `its host's 1-minute load averaged 12.3 on 10 CPUs; Understudy used 3.1 cores`
  - load unknown: `host load unknown (<why>); Understudy used 3.1 cores`
  - cores unknown: `its host's 1-minute load averaged 12.3 on 10 CPUs; Understudy's CPU unknown (<why>)`
  - both unknown: `host load unknown (<why>); Understudy's CPU unknown (<why>)`
- The judge reason at `keepup.go:134` becomes `<msg>: the cluster showed no sign of saturation, so Understudy itself may be the limit (<hostEvidence>)`. No other reason changes, and no status changes (D2).

- [ ] **Step 1: Write the failing tests.**
  - `window_test.go` `TestHostWindow`. Three samples at t, t+1s and t+2s, CPU 0, 1s and 3s, loads 2, 4 and 6 → `Cores 1.5`, `Load1 4`, both OK. One sample → `Cores.OK false` with why `"fewer than two samples in the window"`. Every `LoadErr` = `"no /proc/loadavg"` → `Load1.OK false` with that why. No samples → `Load1` why `"no samples in the window"`.
  - `keepup_test.go`: give `TestJudgeStep`'s base step `Host = {Load1: val(12.3), Cores: val(3.1), CPUs: 10}`. Change the "behind but healthy" expected reason to end `…so Understudy itself may be the limit (its host's 1-minute load averaged 12.3 on 10 CPUs; Understudy used 3.1 cores)`. Add "behind but healthy, host unknown" with `Host.Load1 = {OK: false, Why: "no samples in the window"}` → `…(host load unknown (no samples in the window); Understudy used 3.1 cores)`, still inconclusive. Add `TestHostEvidence` covering all four strings above.
  - `analyze_test.go` `TestAnalyzeStepCutsHostToTheWindow`: `analyzeStep` with ticks inside and outside the window carrying `Host` samples. Want `st.Host` computed only from the in-window ticks.
  - `report_test.go`: extend the missing-cell tests with a step whose `Host.Load1` and `Host.Cores` are not OK → empty cells. Add a positive case: the cell renders `12.3 / 3.1`, and the CSV row ends `…,12.3,3.1,10`.
- [ ] **Step 2: Run** `go test ./internal/window/ ./internal/run/ ./internal/report/ -run 'Host|JudgeStep|AnalyzeStepCutsHost|Missing|CSV' -v`. Expected: build failures for `HostWindow`, `Host` and `hostEvidence`; after stubs, assertion failures on the reason text and cells.
- [ ] **Step 3: Implement.** In `startScraper`, read `hostload.Read()` right after `time.After` fires, before `scrapeAll`. In `analyzeStep`, collect `t.Host` for ticks where `in(t)`, then call `window.Host(samples, runtime.NumCPU())`. In the markdown steps table, add a column `Host load / Understudy cores` just before `Reasons`, using the same missing-value helper the `RH idle (worst)` column uses. Append `host_load1, understudy_cores, cpus` to steps.csv. Bump `ResultSchemaVersion` to 5, with the comment `5: a step's host (1-minute load average, Understudy's cores).`, and fix any test that pins 4.
- [ ] **Step 4: Run** `make check`: PASS, count printed and > 0.
- [ ] **Step 5: Mutation rows:** `Host` uses the first sample twice (`last := samples[0]`); `Load1` divided by `len(samples)` including errored ones; `hostEvidence` swaps `Load1` and `Cores`; `analyzeStep` passes all ticks' samples, not the window's; the reason drops `hostEvidence`; the CSV omits `cpus`. All KILLED.
- [ ] **Step 6: Live check.** `make it-aio` on a quiet lab: 32/32. Then open one `run.json` from a live keep-up test run (or log it from the test) and confirm `steps[].host.load1.ok` and `understudy_cores.ok` are true, with plausible values (cores > 0, at most `cpus`).
- [ ] **Step 7: README.** The keep-up bullet says an inconclusive "may be the limit" step cites its host's 1-minute load and Understudy's cores, and names the steps.csv columns.
- [ ] **Step 8: Commit** (on Jeremy's word): `Keep-up: each step records its host's load and Understudy's CPU, and cites them when Understudy may be the limit`.

### Task 3: Preflight warns when a client quota applies to Understudy

**Files:**
- Modify: `internal/replay/producer.go:43,107` (`const ClientID = "understudy-replay"`, used at both)
- Modify: `internal/consume/observer.go:256` (`const ClientID = "understudy-observer"`)
- Modify: `internal/report/report.go:323` (use `replay.ClientID`)
- Create: `internal/run/quotas.go`, `internal/run/quotas_test.go`
- Modify: `internal/run/engine.go` (call `checkQuotas` right after the `"kafka", "pass"` check at line 192)
- Modify: `internal/run/keepup_integration_test.go` (assert warn), `internal/run/noloss_integration_test.go` (assert pass in `TestLiveNoLossFailsWhenASourcePartitionLandsSwapped`)
- Modify: `README.md` (where preflight checks are described: add the client-quota check)
- Create: `testdata/mutations/quotas.tsv`

**Interfaces:**
- Produces:
  ```go
  // package replay:  const ClientID = "understudy-replay"
  // package consume: const ClientID = "understudy-observer"
  // package run
  var producerQuotaKeys = []string{"producer_byte_rate", "request_percentage"}
  var observerQuotaKeys = []string{"consumer_byte_rate", "request_percentage"}
  // quotasFor lists, sorted and one per entity and key, the quotas in qs that apply to
  // any client in clients (client-id -> keys), connecting as user ("" when not SASL).
  func quotasFor(qs kadm.DescribedClientQuotas, user string, clients map[string][]string) []string
  func (e *engine) checkQuotas(ctx context.Context,
      describe func(context.Context) (kadm.DescribedClientQuotas, error), user string, mirror bool)
  ```
- Matching rules in `quotasFor`:
  - Skip an entity with any `ip` component.
  - A `client-id` component matches if `Name == nil` (default) or `*Name == clientID`.
  - A `user` component matches if `Name == nil`, or `user != ""` and `*Name == user`.
  - An entity applies to a client when all its components match. Report each of its values whose `Key` is in that client's keys, once per (entity, key), even if both clients match.
  - Line format: `entity.String() + " " + key + "=" + strconv.FormatFloat(v, 'f', -1, 64)`, for example `{client-id=understudy-replay} producer_byte_rate=500000`.
- `checkQuotas`:
  - Clients: `replay.ClientID` and `consume.ClientID` when `mirror`, else only `consume.ClientID`.
  - Production `describe` = `func(ctx) { return adm.DescribeClientQuotas(ctx, false, nil) }`.
  - `user` = `cl.Security.SASL.Username` when SASL is set, else `""`.
- Check name `client quotas`. Exact details:
  - error → `warn`: `cannot read client quotas: <err>`
  - none, mirror → `pass`: `no client quota applies to understudy-replay or understudy-observer`, plus ` as user <user>` when `user != ""`. Observe mode: `no client quota applies to understudy-observer`, with the same suffix.
  - some → `warn`: `client quotas apply to Understudy's clients, so a broker can throttle a step by policy: <lines joined by "; ">`

- [ ] **Step 1: Write the failing tests** in `quotas_test.go`:
  - `TestQuotasFor`, a table. Cases:
    - named client-id `understudy-replay` with `producer_byte_rate` → reported;
    - default client-id → reported for both clients' keys;
    - client-id `other` → not reported;
    - named user `alice` with user `"alice"` → reported;
    - named user `alice` with user `""` → not reported (Review Focus 3);
    - default user with user `""` → reported;
    - user `alice` plus client-id `understudy-observer`, `consumer_byte_rate` → reported;
    - an `ip` entity → not reported;
    - `controller_mutation_rate` → not reported;
    - `consumer_byte_rate` on `understudy-replay` only → not reported (producer keys only);
    - `request_percentage` on the default client-id → one line, not two.
  - `TestCheckQuotas`: a `describe` stub returning an error → check `{client quotas, warn, "cannot read client quotas: denied"}` (Review Focus 4). Empty with user `""`, mirror → the pass text with no "as user". Empty with user `alice` → the pass text ending ` as user alice`. Observe mode → only `understudy-observer` named. One quota → the warn text with its line.
- [ ] **Step 2: Run** `go test ./internal/run/ -run 'QuotasFor|CheckQuotas' -v`. Expected: undefined `quotasFor` and `checkQuotas`; after stubs, assertion failures.
- [ ] **Step 3: Implement** `quotas.go`, the two constants (replacing the literals), and the call in `engine.go`. Run `grep -rn '"understudy-replay"\|"understudy-observer"' internal cmd --include=*.go | grep -v _test`: only the two constant definitions remain.
- [ ] **Step 4: Live assertions.**
  - `TestLiveKeepUpBracketsABrokerQuota` wants a check named `client quotas` with status `warn` whose detail contains `{client-id=understudy-replay} producer_byte_rate=500000`. This is also the gate that `DescribeClientQuotas(ctx, false, nil)` returns every quota; if it returns none, this assertion fails.
  - `TestLiveNoLossFailsWhenASourcePartitionLandsSwapped` wants `client quotas` = `pass`. If it fails, the message says: `a quota is set on the lab: a leftover from an interrupted it-aio? see kafka-configs --describe --entity-type clients`.
- [ ] **Step 5: Run** `make check`, then `make it-aio` on a quiet lab: all pass.
- [ ] **Step 6: Mutation rows** in `quotas.tsv`: drop the `ip` skip; let any user component match; drop the `Name == nil` default branch; report every key; swap producer and observer key lists; `checkQuotas` ignores the describe error; the engine skips the call. All KILLED. The engine-call row is integration-only (tags `integration`).
- [ ] **Step 7: README**, then **Commit** (on Jeremy's word): `Preflight: warn when a client quota applies to Understudy's producer or observer`.

### Task 4: Throttle time per step, and a quota reason instead of saturation

**Files:**
- Modify: `internal/replay/producer.go`:
  - `SendSecond.ThrottleMs`
  - `SendWindow.Throttle`
  - `Stats.throttled`
  - the `throttleHook` type
  - `kgo.WithHooks(throttleHook{st})` in `NewProducer` opts
- Modify: `internal/replay/producer_test.go`
- Modify: `internal/run/keepup.go` (`SendSummary.ThrottledMs`; judge), `internal/run/replaymode.go` `sendSummary` (copy the field)
- Modify: `internal/run/keepup_test.go`, `internal/run/analyze_test.go` (`TestSendSummaryIsTheWindows`)
- Modify: `internal/report/markdown.go`, `internal/report/report.go` (column, `throttled_ms` CSV), `internal/report/report_test.go`
- Modify: `internal/run/result.go` (schema comment: append `and send.throttled_ms`)
- Modify: `internal/run/keepup_integration_test.go` (assert throttle)
- Modify: `README.md` (keep-up bullet), `testdata/mutations/replay.tsv`, `testdata/mutations/keepup.tsv`

**Interfaces:**
- Produces:
  ```go
  // package replay
  // SendSecond gains: ThrottleMs int64 `json:"throttle_ms"` // broker throttle on this client in this second, summed over brokers
  // SendWindow gains: Throttle time.Duration
  func (s *Stats) throttled(at time.Time, d time.Duration) // adds ceil(d in ms) to at's second; does not advance newest
  type throttleHook struct{ st *Stats }
  func (h throttleHook) OnBrokerThrottle(_ kgo.BrokerMetadata, d time.Duration, _ bool) // h.st.throttled(time.Now(), d)
  var _ kgo.HookBrokerThrottle = throttleHook{}
  // package run
  // SendSummary gains: ThrottledMs float64 `json:"throttled_ms"`
  ```
- Rounding: `ms := int64((d + time.Millisecond - 1) / time.Millisecond)`, so any throttle counts at least 1 ms.
- Judge, with `note := fmt.Sprintf("brokers throttled Understudy for %.1f s in the window: a client quota or a cluster limit", snd.ThrottledMs/1000)`:
  - In the `!landed && (sentOK || ackSlow)` branch, when `ThrottledMs > 0`: `the cluster acknowledged %d of %d scheduled records (ack p99 %.0f ms); <note>` (fail, as now).
  - In the `!sentOK` branch, when `ThrottledMs > 0`: `f("%s; %s", msg, note)`, which is a **fail** (D1). Otherwise unchanged: a fail if saturated or ack-slow, else inconclusive with the host evidence from Task 2.
  - A step that kept up but was throttled: no reason, status unchanged (Review Focus 5).

- [ ] **Step 1: Write the failing tests.**
  - `producer_test.go` `TestStatsWindowSumsThrottle`: `throttled(t0, 30ms)`, `throttled(t0, 20ms)`, `throttled(t0+1s, 400µs)`, `throttled(t0+5s, 10ms)`. Want `Window(t0, t0+2).Throttle == 51ms`; the t0+5s throttle is outside. Also `TestThrottleHookRecords`: `throttleHook{st}.OnBrokerThrottle(kgo.BrokerMetadata{}, 30*time.Millisecond, true)`, then the current second's window shows 30 ms.
  - `keepup_test.go` `TestJudgeStep` cases (base `Send.ThrottledMs = 0`):
    - "throttled, behind, healthy cluster": `s.Send.Sent, s.Send.Acked, s.Send.ThrottledMs = 7000, 7000, 4200` → `fail`, `fell behind schedule: sent 7000 of 10000 scheduled records, p99 send delay 2 ms; brokers throttled Understudy for 4.2 s in the window: a client quota or a cluster limit`.
    - "throttled, acks short": `s.Send.Acked, s.Send.ThrottledMs = 9000, 1500` → `fail`, `the cluster acknowledged 9000 of 10000 scheduled records (ack p99 5 ms); brokers throttled Understudy for 1.5 s in the window: a client quota or a cluster limit`.
    - "throttled but kept up": `s.Send.ThrottledMs = 300` → `pass`, no reasons.
  - `analyze_test.go`: `TestSendSummaryIsTheWindows` wants `ThrottledMs` = the window's `Throttle` in ms.
  - `report_test.go`: a `Throttled s` cell showing `4.2`, and the steps.csv row ending `…,4200`.
- [ ] **Step 2: Run** `go test ./internal/replay/ ./internal/run/ ./internal/report/ -run 'Throttle|JudgeStep|SendSummary|CSV' -v`. Expected: undefined `throttled`, `throttleHook` and `ThrottledMs`; after stubs, assertion failures.
- [ ] **Step 3: Implement.** In the markdown steps table, add a `Throttled s` column just before `Reasons`, and append `throttled_ms` to steps.csv. The `ResultSchemaVersion` comment becomes `5: a step's host (1-minute load average, Understudy's cores) and send.throttled_ms.`
- [ ] **Step 4: Live assertion** in `TestLiveKeepUpBracketsABrokerQuota`:
  - The step whose `Multiple == CapacityHigh` has `Send.ThrottledMs > 0` and a reason containing `a client quota or a cluster limit`.
  - The 1x step has `Send.ThrottledMs == 0`: 200 KB/s is under the 500 KB/s quota.
  - Capacity stays `[2, 3)`.
  - If the 1x assertion flakes, report it with the observed value; do not loosen it.
- [ ] **Step 5: Run** `make check`, then `make it-aio` on a quiet lab: all pass.
- [ ] **Step 6: Mutation rows:**
  - `throttled` rounds down (`d / time.Millisecond`);
  - `Window` drops `Throttle`;
  - `NewProducer` leaves out `kgo.WithHooks(throttleHook{st})` (integration row);
  - the judge's `!sentOK` throttle branch removed (back to inconclusive);
  - `note` dropped from the acks-short branch;
  - `sendSummary` doesn't copy the field.

  All KILLED.
- [ ] **Step 7: README**, then **Commit** (on Jeremy's word): `Keep-up: count broker throttle per step and name a client quota instead of saturation`.

---

## Finish

- [ ] `make check`, `make cross` and `make it-aio` on a quiet lab (no client quotas set beforehand; the top CPU users listed), with output pasted.
- [ ] Every mutation file this plan touched, run once more together: all KILLED.
- [ ] Update `HANDOFF.md` (local): what shipped, the D1 answer, and the out-of-scope list.
