# The HTML report: Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** every run writes `report.html`, one offline page with the verdicts, two charts, every table and the Markdown and CSVs inside it; `output.formats` decides which files a run writes; `results/latest` points at the newest run.

**Architecture:** `markdown.go`'s cells and prose become functions that return plain text. `report.md` adds its marks to them, and a new `page.go` puts the same strings into an embedded `html/template`. A headless Chrome, driven by Go tests behind a build tag, checks what only a browser shows. Nothing calls the page until task 5 wires it into `Write` and `Rebuild`.

**Tech Stack:** Go 1.26, standard library only (`html/template`, `embed`, `encoding/xml` in tests). Chrome for `make html-smoke`.

**Spec:** `docs/superpowers/specs/2026-12-29-html-report-design.md`. Read it whole: D1 to D13 are decided, and D12's texts aren't repeated here.

## Global Constraints

- Go 1.26, `CGO_ENABLED=0`. `go.mod` and `go.sum` don't change.
- No new field in `run.json`, no new schema version (13 stays), no change to the test hash.
- **Not touched:** `internal/replay`, and `keepUp`, `analyzeStep` and `judge` in `internal/run`. `internal/run` gets one new file, `limits.go`, and no other change outside its tests.
- Tracked files are changed with the Edit and Write tools only, never `sed`, `awk` or shell redirection. **Golden files are the one exception:** with `UNDERSTUDY_GOLDEN_OUT=<folder outside the repo>` a golden test writes its files there. Copy them in by name and read the diff. No test ever writes into the repo.
- **`report.md` keeps its bytes.** Under `internal/report/testdata/schema-11` and `schema-12` nothing changes, except two `report.md` in task 1's second commit.
- **D12's texts are used word for word.** Its times, counts and rates are examples. The texts this plan adds are in "Where this plan differs from the spec", and nowhere else.
- A value that `report.md` shows is formatted once, by the shared function. `page.go` never formats it again.
- The page has no script, no `style=` attribute, no link that leaves it, no "made at" time and no version but the run's own. Two conversions to a safe type exist: `template.CSS` for the style sheet and `template.HTMLAttr` for the policy.
- **Test first:** a new test fails on its assertion before the code exists. A failure to compile, or zero tests collected, doesn't count: write the signature with a zero return first.
- **Every new or changed test has a mutation row that kills it,** in `testdata/mutations/html.tsv` (format: the header of `scripts/mutate.sh`; six columns, TAB-separated: file, old, new, package, `unit`, `-run ^TestX$`; `old` occurs exactly once in its file). Run your rows from a scratch copy with `bash scripts/mutate.sh <tsv>`. Expected: `mutants: N run, N killed, 0 survived, 0 broken`. Read each log: the named test failed on its assertion. A row whose target you change is repointed, never dropped. **Exempt:** tests behind the tag `chrome`. Their bad pages are the proof, and they run in the same command.
- `make check` exits 0 at the end of every task, with `failed=0` in its `tests:` line.
- Fixtures, pictures and docs hold no name of a real host, cluster or user.
- One branch, `html-report`, on top of main `9916e13` (which holds `report-texts`, #29), one commit per task (task 1: two), named paths only, never `.planning/`, `.serena/` or `.DS_Store`. Implementers never push. Commits end with exactly:

  ```
  Co-Authored-By: Claude <model> <noreply@anthropic.com>
  Claude-Session: https://claude.ai/code/session_01Lec53JXVnaJS53T1aGa8vS
  ```

- Line numbers are from `26b7821`. The maintainer has a throwaway prototype of the page and a Chrome driver of 251 lines. The controller hands them to tasks 2 to 4. They show the places; the spec and this plan win.

## Review Focus

1. **A series that is 0 from start to end,** such as the lag of a healthy group: a flat line at 0 and an axis from 0 to 1, no `NaN` in the page (Task 4, `TestChartOfZeros`).
2. **An error text of 2,000 characters without a space, on a phone:** shown whole, and the page doesn't scroll sideways (Task 3, `TestSmokeGoodPages`).
3. **A run over midnight or New Year:** the header, the line under the ladder and the chart's axis say which day it is (Task 2, `TestPageHeader` and `TestPageLadder`; Task 4, `TestChartClock`).
4. **`understudy report results/latest`:** the folder behind the link is rebuilt, and the link stays a link (Task 5, `TestReportThroughLatest`).
5. **`latest` points at a folder somebody deleted:** the next run moves it, without a word (Task 5, `TestLatest`).

## Where this plan differs from the spec

Each is the smallest change found. The builder follows this list.

| | The spec | This plan |
|---|---|---|
| C1 | D2, task 1 and the anti-goals: no byte of `report.md` changes | One exception, as its own commit: a run whose `keep_up.verdict` is empty loses the bare `****` under `## Keep-up`. That is `mirror-failed` and `shadow-failed` in `testdata/schema-12`. The empty code block under `## Verdict` of the same runs stays. The page doesn't need this change. Decided: it stays in task 1 |
| C2 | D6: panel 3 "when the group is on", and an empty panel that says `The consumer group was off.` | Panel 3 is in every run that has a `consumer` in `run.json`. With 0 members it is empty and says so |
| C3 | D3: the page's own counts use `run.Thousands`; D5's examples `1066667 of 1066667`, `(17780)` don't | D5's table is the exception: its counts have no separators, like the cells of `report.md` beside them |
| C4 | D3: no window when `window_end` is zero | The rule `markdown.go` has since `report-texts`: also when the window ends where it starts. One function, `unmeasured`, for both files |
| C5 | D7: each run of right-to-left letters in `<bdi>`. D6: an empty panel says why in the SVG | `<bdi>` is in HTML text only. The SVG and its `aria-label` hold no text from the data. The one that would be there, an empty panel's reason, can be a long scrape error, and SVG text doesn't wrap: it stands as HTML under the chart. The tab's title can't hold an element |
| C6 | D6: an empty panel names the metric, the error, or the group | When `run.json` holds none of the three: `Nothing was measured here.` |
| C7 | D12, observe mode's caption doesn't say that D6 leaves out part seconds | It ends with `The first and last second are left out of the rates: they aren't whole.` |
| C8 | D12: `1 metric read failed while a step was measured.` | Without a ladder there is no step: `1 metric read failed while the traffic was measured.` / `3 metric reads failed …` |
| C9 | D3: "the page takes the limits from `keepup.go`", whose constants aren't exported | `internal/run/limits.go` returns them. The three limits that are `> 0` in `judge` have no constant, so a test runs `judge` at the limit and just over it |
| C10 | Tests: "every string replaced by hostile text" | Strings that steer the layout (status, mode, kind, source and metric names, formats, isolation tag) are replaced one at a time, times never. All others together. A cluster's name steers too, because it is a key of `config.clusters`. Of `generator_file` only the last path element is shown, as in `report.md` |
| C11 | D12 has no text for these | One passed check: `1 check passed`. Over New Year: `31 December 2026, 22:59, to 1 January 2027, 00:33 UTC`. A status that this build doesn't know: `This run ended with the status <status>.` |
| C12 | D13 | Also `STATUS.md:31`, `README.md:142` and the package comment of `report.go` |
| C13 | D2 cites `markdown.go:265` | Now `:275` |
| C14 | D12's caption of chart A doesn't explain the bars on top, and a limit on the axis has no name | When a run has them: `Thin gray bars on top: planned pauses and bursts.` The legend names the dashed line: `p99 limit, 100 ms` |
| C15 | D6: catch-up's bands `steady`, `consumer stopped` and `clearing`, each named in the drawing if its name fits | When one of the three doesn't fit, the drawing has one name over all of them: `catch-up`. The folded table keeps the three. A catch-up that ended early ends its last band at `Ended`, so none of its time looks like a step's |

---

### Task 1: Shared tables

**Files:**
- Modify: `internal/report/markdown.go`. The functions stay beside their renderer: then no mutation row has to change its file
- Create: `internal/report/testdata/report-md/<slug>.md`, one for each of the 17 fixtures (15 of today, two from step 1); `testdata/mutations/html.tsv`
- Test: create `internal/report/markdown_test.go`; modify `rebuild_test.go` (the two fixtures, and their names in the schema-12 exclusion at `:407`)
- Modify: the rows in `testdata/mutations/*.tsv` whose target text changes
- Second commit: `markdown.go`, `testdata/schema-12/{mirror-failed,shadow-failed}/report.md`, their two copies, and the comment above `TestRebuildsSchema12FoldersByteForByte` (`rebuild_test.go:396`)

**Interfaces:**
- Consumes: `hardware(r)`, `tunings(r)`, `worst*`, `measuredEndpoints` in `report.go`.
- Produces, all in package `report`, all plain text without a Markdown mark or a `\|`:

```go
// table is one table of the report. Every row is as wide as Head, and Head is set without rows too.
type table struct {
	Head []string
	Rows [][]string
}

func headlineTable(r *run.Result) table  // no rows with a ladder, or when unmeasured
func conditionsTable(r *run.Result) table
func catchUpTable(r *run.Result) table    // no rows when it is nil or "not run"
func timelineTable(r *run.Result) table   // the same rule
func brokerLossTable(r *run.Result) table // the same rule
func groupsTable(r *run.Result) table
func preflightTable(r *run.Result) table // status as run.json has it; report.md writes it in capitals
func brokersTable(r *run.Result) table
func nodesTable(r *run.Result) table
func hardwareTable(r *run.Result) table
func tuningsTable(r *run.Result) table // the values set away from their defaults

// spread is a distribution in ms, or Why there is none ("n/a (group off)"). Note follows
// either: "; 3 missed (cap reached)". String is report.md's cell.
type spread struct{ P50, P90, P99, Max, Why, Note string }

type stepRow struct {
	Step, Multiple, Status              string // "2", "3x (refine)", "inconclusive"
	Acked, Sent, Scheduled, BytesPerSec string
	Delay, Ack, E2E, Group              spread
	Idle, Produce, Load, Cores, Throttled string
	Lag, LagThrottled                   string
	Reasons                             []string
}
func stepRows(r *run.Result) []stepRow // in the order they ran

type aboutRun struct {
	Name, ConfigPath, TestHash, Cluster, ClusterHash, Tag string
	Traffic, GeneratorHash, Window, Length, Tool          string // Length: "40 s" or "not measured"
	Dirty                                                 bool
	Command, CommandNote                                  string
}
func about(r *run.Result) aboutRun

type gapRow struct{ At, Step, Multiple, Endpoint, Err string }
func gapRows(r *run.Result) []gapRow

func unmeasured(r *run.Result) bool
func stepName(step, multiple string) string // "0 (1x)"; without a step, multiple alone

// The prose that both files use. "" or nil when it doesn't apply.
func consumerProse(r *run.Result) string   // after "Understudy's consumer group: "
func replayProse(r *run.Result) []string   // replayed or tailed, conditions, connections, same cluster
func groupE2EProse(r *run.Result) string
func conditionsProse(r *run.Result) string
func brokerLossProse(r *run.Result) string
func poolsProse(r *run.Result) string
func gapsProse(r *run.Result) string // the lead of the gaps, or the sentence in their place
const (
	catchUpProse = "…" // the "best case" sentence
	tuningsProse = "…" // with a %s for the name tunings.csv, which report.md puts in backticks
)
```

In `brokersTable`, `nodesTable` and `groupsTable` a run with a ladder has the columns `Step` and `Multiple` first, and `report.md` joins them with `stepName`. Catch-up's row in the groups has an empty step and `catch-up drain`. The names `conditionsNote` and `brokerLossNote` are taken by the tests.

- [ ] **Step 1: two fixtures, then `TestMarkdownKeepsItsBytes`.** No fixture has a node, and ten pieces of `markdown.go` run in no test of the package, so nothing would show that they moved wrongly. Add `mirror with nodes` and `observe with nodes` to `goldenFixtures()`: nodes `n1` and `n2`, `n2` with one failed scrape; a step that is a refinement; `warmupMinutes: 3`; in observe mode no end-to-end latency and an idle value on both brokers. No folder of `testdata/schema-12` belongs to them. Proof: `go test -coverprofile` on the package has no block of `markdown.go` with count 0.
  Then the test. For each fixture of `goldenFixtures()`: `Markdown(fx.r)` equals `testdata/report-md/<slug>.md`, and the folder holds no other file. The test counts what it compared and fails at 0. With `UNDERSTUDY_GOLDEN_OUT` set it writes the 17 files there and still compares.
  Run: `go test -count=1 -v -run '^TestMarkdownKeepsItsBytes$' ./internal/report/`. Expected: FAIL, 17 times `no stored copy`.
- [ ] **Step 2: store the copies from the unchanged `markdown.go`.** Prove it: `git diff --stat internal/report/markdown.go` prints nothing, and for the 12 fixtures of schema 12 `cmp` finds each copy equal to `testdata/schema-12/<slug>/report.md`. The test passes.
- [ ] **Step 3: `TestSharedCellsArePlain`,** with stubs that return zero values:
  - `stepRows(keepUpSample())[1]`: `Status` is `fail`, `Ack` is `spread{P50: "700.0", P90: "1200.0", P99: "1500.0", Max: "2400.0"}` and prints as `700.0 / 1200.0 / 1500.0 / 2400.0 ms`; `Acked`, `Sent`, `Scheduled` are `5900`, `6000`, `8000`; `Reasons` has the two entries of the sample.
  - With the group off, `Group.Why` is `n/a (group off)`. With 3 missed and the cap reached, `Note` is `; 3 missed (cap reached)`.
  - A check whose detail is `a|b`: the cell is `a|b`, and `report.md` has `a\|b`.
  - `about(sample())`: `TestHash` is `0123456789ab`; no field contains a backtick or `**`.
  - `headlineTable(sample())`, row `E2E clock`: no `**`, while `report.md` has them.
  - Every function on every fixture: each row is as wide as `Head`.
- [ ] **Step 4: move.** `Markdown` keeps its order, headings and marks, and takes every cell and sentence from the functions. A helper `mdTable(p, t table, escaped func(row []string, col int) bool)` writes a table and escapes the `|` in the cells that the function names; `nil` means none. They are exactly the cells that go through `esc` today, or the bytes move. A column isn't enough: in the headline table it is only the value of `E2E clock` and of `Cross-check: …`, in the broker-loss table only that of `Status`, `E2E p99`, `Sends in the event` and `Host`, in the timeline only `confirmed (…)`. Marks inside a cell (the bold status of `E2E clock` and of a step, preflight's capitals) are added by `report.md`'s renderer to a copy of the cell.
- [ ] **Step 5: the mutation rows.** 161 rows name `markdown.go`. `make mutation-targets` lists those whose text is gone: repoint each to the line that now does the same thing. Then run all 161, not only the ones you changed: collect them into a scratch `.tsv` with `grep -h '^internal/report/markdown\.go'`, and run `mutate.sh` on it. Expected: `mutants: 161 run, 161 killed, 0 survived, 0 broken`.
- [ ] **Step 6:** new rows in `html.tsv`: one decimal more in `spread`'s values; the escape dropped in `mdTable`; the last row of `brokersTable` dropped. Killed by step 1's or step 3's test.
- [ ] **Step 7:** `make check` exits 0. `git status --short internal/report/testdata/schema-12` prints nothing. Commit: `report: the tables and prose of report.md as shared functions`
- [ ] **Step 8: the bare `****`** (C1). `TestMarkdownWithoutAKeepUpVerdict`: for `mirror failed` and `shadow failed`, `report.md` has no line that is `****`, and after `## Keep-up` and one empty line comes the replay sentence. It fails first. Then print the verdict's paragraph only when there is a verdict, and write the four stored files again. `git diff` shows the same two lines gone in each, and nothing else. The comment at `rebuild_test.go:396` names this second exception. Mutation row: the condition replaced by `true`.
- [ ] **Step 9:** `make check` exits 0. Commit: `report: no empty bold line for a keep-up without a verdict`

### Task 2: The page without charts

**Files:**
- Create: `internal/report/page.go`, `internal/report/page.tmpl`, `internal/report/page.css`, `internal/run/limits.go`
- Test: create `internal/report/page_test.go`, `internal/run/limits_test.go`
- Modify: `testdata/mutations/html.tsv`

**Interfaces:**
- Consumes: everything task 1 produces.
- Produces:
  - `func page(r *run.Result, files map[string][]byte) ([]byte, error)`: `files` is what `render(r)` returns. Nothing outside the tests calls it yet.
  - `var maxEmbed = 32 << 20`, a variable so that a test can lower it.
  - `type verdictRow struct{ Test, Word, Sentence, Question string }`, `func verdictRows(r *run.Result) []verdictRow`: four, in the order of `Verdicts()`; `nil` in observe mode.
  - `func stateWord(status string) string`: `pass` is `Pass`, `not run` is `Not run`, `warn` is `Warning`, an unknown status is `""`.
  - Every cell that holds a number has the class `num`. Task 3 checks that none of them breaks over two lines.
  - In `internal/run`: `type Limits struct{ MinIdle, KeptSchedule, MaxDelayMs, MinMatched, MaxSteal float64 }`, `func FixedLimits() Limits`.
  - In the tests: `func parsePage(t *testing.T, b []byte) *node`, with `type node struct{ Name string; Attr map[string]string; Kids []*node; Text string }`, `(*node).text() string`, `(*node).id(string) *node`, `(*node).all(name string) []*node`. It reads with `encoding/xml` in strict mode. Also `func failedPreflight() *run.Result`: a run of status `failed` with one failed, one warned and two passed checks. `goldenFixtures` has none.
  - Section IDs, which the links and later tasks use: `verdict`, `rely`, `keep-up`, `measured`, `over-time`, `catch-up`, `broker-loss`, `no-loss`, `groups`, `brokers`, `preflight`, `settings`, `gaps`, `about`, `files`.

**How it is built:**
- `page` fills one struct of plain strings and executes `page.tmpl`. Then one pass over the finished bytes writes out, as `\u202e`, every control character except tab and newline (Unicode category Cc), the direction characters U+061C, U+200E, U+200F, U+202A to U+202E and U+2066 to U+2069, and U+FFFE and U+FFFF, which XML forbids.
- A template named `text` puts a value into the page: a function splits it into runs, and the template puts the right-to-left ones in `<bdi>`. No third safe type is needed.
- A download is `href="data:text/csv;charset=utf-8;base64,{{.Data}}"`, with the scheme in the template: `html/template` replaces a whole `data:` value.
- `page.css` has no `<` and no `&`, so the page stays well-formed.
- The bars of the ladder and of D5 are SVG `rect`s, because the policy ignores `style=`. A ladder bar's length is the rate's share of the highest rate asked for. A rate that never ran has an outline.
- `report.md` is always complete, so steps keep their number there. On the page the open tables name a step by `Multiple`; only the folded ones have `Step` too.

- [ ] **Step 1: `TestFixedLimits`** in `internal/run`. `FixedLimits()` is `Limits{0.20, 0.99, 1000, 0.99, 0.05}`. Then a table through `judge`, from one passing step: idle 0.20 passes, 0.1999 fails; 1 under-replicated partition fails; 1 ISR shrink fails; 1 failed send fails; 9900 of 10000 acknowledged pass, 9899 fail. These pass at the limit and are inconclusive just over it: 9900 and 9899 of 10000 sent; a p99 send delay of 1000 and 1001; 9900 and 9899 of 10000 matched; steal 0.05 and 0.0501. The test's comment says: a change here needs a new schema version, because the page states these limits for every folder it can read.
  Mutation rows on `internal/run/keepup.go`, one per value: `minRequestHandlerIdle = 0.20` to `0.25`; `maxSteal              = 0.05` to `0.06`; `keptSchedule          = 0.99` to `0.98`; `maxSendDelayMs        = 1000` to `2000`; `minMatched            = 0.99` to `0.98`; `if snd.Failed > 0 {` to `if snd.Failed > 1 {`; and the two `case v.V > 0:` in front of the under-replicated and the ISR text, each with the line after it so that `old` is unique, to `v.V > 1`.
- [ ] **Step 2: `TestPageIsStrict`,** for every fixture: `parsePage` accepts it. Element and attribute names are in two lists in the test. No `script`, no `on…`, no `style` attribute. Every `href` is `#…` with an existing ID, or starts with `data:text/`. IDs are unique. The policy is the first element after the charset, equals D7's text, and its hash is the SHA-256 of the text in `<style>`. A scan of `page.go` finds exactly one `template.CSS(`, one `template.HTMLAttr(` and no other `template.` conversion.
- [ ] **Step 3: `TestPageDownloads`.** The six links decode to the bytes in `files`, under their file names, each with its size beside it (`640 B`, `12 kB`, `3.2 MB`: decimal, one digit after the point below 10). The sizes are tested with a `files` map of made-up contents. With `maxEmbed` at the size of `report.md`, the largest of the six in `mirror, every test`, it is a link; at one byte less there is no link but D12's text with its name, and the other five are links. D12's line for paper is on the page.
- [ ] **Step 4: `TestPageNoDrift`,** for every fixture. By reflection over what the shared functions return, collect every cell that isn't empty, every reason and every sentence, and also `r.Reason`, `r.Verdicts()` without their marks, and `r.Notes`. Count each text per section: the section has it at least as often as the functions return it. The exceptions are a list in the test, each with its reason: `Step` in the open tables (named by rate there), a status (compared through `stateWord`), `n/a` halves that the page writes once for a whole `spread`. The test fails when it compared fewer than 100 texts over all fixtures, or when an exception no longer applies.
- [ ] **Step 5: `TestPageVerdicts`.** Word and sentence for each case:

| Case | Word | Sentence |
|---|---|---|
| keep-up `✅ Sustains …`, with steps | Pass | the text without the mark |
| `❌ …`, with steps | Fail | the same |
| `⚠️ …`, with steps | Inconclusive | the same |
| `⚠️ …`, no finished step | Not run | the text without the mark |
| `""`, enabled | Not run | `The run ended before this test.` |
| no known mark | none | the text, whole |
| catch-up `not run` | Not run | its own |
| broker-loss `degraded` | Degraded | its own |
| broker-loss with an unknown status | none | the text, whole |
| enabled, no result | Not run | `The run ended before this test.` |
| `enabled: false`, no result | Off | `Not part of this run.` |
| no flag, no result | Not recorded | none |

  Each row also has D12's question. Observe mode has D12's sentence and no row. None of the marks ✅, ❌ and ⚠️ is in the page's text. (A note may hold an emoji of its own: `observe odd values` does.)
- [ ] **Step 6: `TestPageLadder`.** Asked 0.5, 1, 2, 5; ran 1 (fail), 0.5 (pass), a refinement at 0.75 (inconclusive): the rows are 0.5x Pass, 0.75x Inconclusive, 1x Fail, 2x Not run, 5x Not run. Records per second is acknowledged over the window's seconds, rounded to a whole number, through `run.Thousands`; a rate that never ran has none. Without rates in the config: only the steps that ran. The steps' table has the same order. Below it D12's line for mirror, from `source.window` and `replay.window_records`, its length through `run.Span`, with the end's date when it is another day; D12's line for shadow; no line when the window isn't in `run.json`.
- [ ] **Step 7: `TestPageLimits`.** From a step that passed at 5x, D5's seven rows with their texts, without the consumer row when the group is off, and the bar widths for p99 25 of 100 (a quarter) and idle 0.6 (half). It takes the highest rate that passed, a refinement too. More acknowledged than due adds D5's sentence. Node metrics and the group add theirs to the sentence on Understudy itself. No pass: no such part. No `p99Ms` in the config: no p99 row.
- [ ] **Step 8: `TestPageHeader`,** and the tab's title: a run within a day; over midnight; over New Year (C11); no tag, no brackets; no start time, no date and no comma left behind; `Rerun of`. Steps 6 to 8 run under `inZone` (`rebuild_test.go:243`) with a zone that isn't UTC, or the mutant `Local()` lives on a machine in UTC.
- [ ] **Step 9: `TestPageStates`,** a table with one fixture each, made from the samples: what the banner, `rely` and the sections say.
  - Banner. Status `complete`: none. `aborted`: D12's stopped text, and `Keep-up finished 2 of the 4 rates it was asked to test.` when a rate that was asked for never ran and no step ended the ladder. Refinements don't count as asked. `failed` with a failed check: D12's text with the check's name and detail. `failed` without one: the text with the reason. Another status: C11.
  - Each line of `rely` once with its condition and once without: isolation tag `contended`; a `+dirty` build; source and target one cluster, and something was replayed; a clock with a status that isn't gateable; conditions set, and a step ran; 0, 1 and 2 warnings; 0, 1 and 3 failed reads, with a ladder and without (C8). None applies: no section.
  - Sections: failed preflight has no keep-up part but the verdict rows; a run without a ladder has `measured` and no `keep-up`; no broker left: broker loss without a timeline, and D12's text; no-loss with nothing acknowledged and nothing found: no section; no window: `No window was measured.` and no sentence about reads that succeeded; no nodes: D12's text; a failed and an inconclusive step have D12's headings, with one line for each reason; `gaps` is always there and its notes aren't in a `details`; passed checks are folded, failed and warned ones aren't.
  - Every folder of `testdata/schema-12`, loaded with `reportReader.Load`: a page, no error, and in the page's text (not its bytes: base64 can hold them by chance) no `January 0001`, no `0001-01-01`, no `<nil>`, no `NaN`.
- [ ] **Step 10: `TestPageHostileText`.** The fixture `mirror, every test` lacks some texts, so the test adds them: status `aborted`, a reason, a note, `rerun_of`, an observed group, a failed and a warned check. As JSON, every free string that isn't empty is then replaced by `</script></style><img src=x onerror=alert(1)>"'&|` + U+202E + `שלום 12` + NUL + a number of its own (C10). The page has the same elements as the untouched one, `bdi` aside. Each text whose number is in `Markdown`'s output is on the page too, unchanged but for two marks: `\u202e` written out, and U+FFFD for the NUL. A verdict keeps its mark in front of the hostile text: without it the row has no sign, and the elements differ. Then each steering string by itself, the cluster's name among them: a page, no error, no new element name.
- [ ] **Step 11:** run them. Expected: each fails on its assertion.
- [ ] **Step 12: implement.** The order of the sections is D4's, the look and the phone and print rules are D11's. The labels of the no-loss counts, which D12 doesn't have: `Acknowledged`, `Read back`, `Lost`, `Not read back by the end`, `Deleted by retention before the read`, `Duplicate, or another writer's`, `Out of order`, `Failed sends`, `Unsent when a step ended`.
- [ ] **Step 13: mutation rows,** each KILLED:

| File | Mutant | Test |
|---|---|---|
| `page.tmpl` | a `<script></script>` before `</main>`; an `https://` link; `id="files"` renamed; a column of the brokers' table dropped; the section `groups` dropped | `TestPageIsStrict`, `TestPageNoDrift` |
| `page.go` | the hash taken of the style plus a space; two downloads swapped; `> maxEmbed` to `> 2*maxEmbed` | `TestPageIsStrict`, `TestPageDownloads` |
| `page.go` | the reason put in as `template.HTML`; the pass over control characters skipped; the split into runs skipped | `TestPageHostileText` |
| `page.go` | the rows in the order they ran; the word taken from the mark without looking at the steps; the highest rate instead of the highest that passed; `Local()` for `UTC()` | steps 5 to 8 |
| `page.go` | each condition of step 9 inverted | `TestPageStates` |

- [ ] **Step 14:** `make check` exits 0. Commit: `report: the HTML page, without charts`

### Task 3: The page in a real browser

**Files:**
- Create, all with `//go:build chrome`: `internal/report/chrome_test.go` (the driver), `internal/report/pdftext_test.go`, `internal/report/smoke_test.go`
- Modify: `Makefile` (`html-smoke`, `.PHONY`, `vet`), `.github/workflows/ci.yml`

**Interfaces:**
- Consumes: `page`, the section IDs, `goldenFixtures`.
- Produces, for task 4:
  - `func findChrome() (string, error)`: `CHROME_BIN`, then `google-chrome`, `google-chrome-stable`, `chromium`, `chromium-browser` on the path, then the usual place on macOS.
  - `func startChrome(t *testing.T) *chrome`: headless, `--remote-debugging-pipe`, a profile in `t.TempDir()`. No Chrome is `t.Fatal`, never a skip. It ends its own process and no other.
  - `type finding struct{ Check, Detail string }`, `func inspect(t *testing.T, c *chrome, html []byte, files map[string][]byte) []finding`: writes the page to a temporary folder, opens it from `file://` with scripts on, and runs every check at 375 and 1280 px, light and dark.
  - `func pdfText(b []byte) (string, error)`: inflates the streams and maps glyphs through each font's `ToUnicode`. Codes are one byte in Type 3 fonts and two in Type 0: take the width from `begincodespacerange`. A PDF with no text is an error.

**The checks:**

| Name | Red when |
|---|---|
| `listener` | a server on `127.0.0.1` in the test got a request |
| `request` | the browser asked for anything but the page |
| `console` | a console or log message, with its text |
| `style` | the body doesn't have the style sheet's font size |
| `download` | a click saves another name or other bytes than `files` has |
| `sideways` | the page is wider than the window |
| `overlap` | the boxes of two `svg text` in one figure cross |
| `broken` | an element of class `num`, or a `th`, takes more than one line |
| `paper` | the PDF misses text that a folded part has, or holds `data:text` |

- [ ] **Step 1: `TestSmokeBadPages`.** Each page is a good one with one change. The test compares the whole set of check names:

| Bad page | Red, and nothing else |
|---|---|
| a picture from the listener, the policy removed | `listener`, `request` |
| the same with the policy | `request`, `console` that names `img-src` |
| an inline script | `console` that names `script-src` |
| one more space in the style | `style`, `console` that names `style-src` |
| one byte of a download changed | `download` |
| a box 2000 px wide outside a scroll box | `sideways` |
| two chart labels at one place | `overlap` |
| a number in a cell 20 px wide that may break | `broken` |
| the print rules removed | `paper` |

  The two labels need a hand-made SVG, because no chart exists yet. If a page shows more names than its row, because Chrome reports a fault twice, change the row and say why in the commit: the point is that no row is green and no two rows are red for one reason.
- [ ] **Step 2: `TestSmokeGoodPages`,** from fixtures: all tests, stopped, task 2's `failedPreflight()`, observe, and one stopped run whose reason is 2,000 letters without a space. `inspect` finds nothing. The test counts pages and downloads and fails when fewer than 5 pages or 30 downloads were checked. At 375 px `verdict` ends within two screens of 800 px; at 1280 × 900 it is on the first.
- [ ] **Step 3:** with `HTML_SMOKE_PICTURES=<absolute folder>` set, the good pages are saved there as `<fixture>-<width>-<light|dark>.png`. Without it nothing is saved.
- [ ] **Step 4: the gate.** `make html-smoke` echoes and runs `bash scripts/gotest-count.sh -tags chrome -run '^TestSmoke' ./internal/report/`. `vet` gets `-tags integration,chrome`. Run it. Expected: `failed=0 skipped=0`, and each test in `ran`. Run it once more with `CHROME_BIN=/nonexistent`. Expected: exit 1 and `no Chrome found`.
- [ ] **Step 5: what the browser finds in task 2's page is fixed here,** with the check that found it. A fix in `page.css` or `page.tmpl` that `encoding/xml` can see also gets a test in `page_test.go` and its mutation row.
- [ ] **Step 6: CI.** A step `make html-smoke` after `make check` in `ci.yml`, with a comment on what it proves. Nobody has tried Chrome on `ubuntu-latest`: the controller watches the first run. If it can't run there, the step goes, and `ci.yml`'s header lists it with the local gates.
- [ ] **Step 7:** `make check` and `make html-smoke` exit 0. Commit: `report: check the page in a real browser`

### Task 4: The charts

**Files:**
- Create: `internal/report/chart.go`, `internal/report/testdata/report-md/<slug of the new fixture>.md`
- Test: create `internal/report/chart_test.go`; modify `rebuild_test.go` (the fixture, and its name in the schema-12 exclusion at `:407`), `smoke_test.go`, `page_test.go`
- Modify: `page.go`, `page.tmpl`, `page.css`, `testdata/mutations/html.tsv`

**Interfaces:**
- Consumes: `page`, `inspect`, `pdfText`; `r.Series []run.Point`; the times in `Step`, `CatchUp` and `BrokerLoss`; `Preflight.BrokerMetrics[].Missing`.
- Produces:

```go
type point struct{ T, V float64 } // Unix seconds in chart A, seconds from the leave in chart B
type line struct {
	Name, Class string // Class: "blue" or "gray"
	Points      []point
}
type panel struct {
	Title string
	Lines []line
	Limit *float64
	Why   string // why it is empty: HTML under the chart, never SVG text
}
type band struct {
	Name     string
	From, To float64
	Shaded   bool
}
type chart struct {
	Title    string
	From, To float64
	Clock    bool // the x axis is a UTC clock
	Panels   []panel
	Bands    []band
	Events   []band // pauses and bursts, thin bars on top
}

func runChart(r *run.Result) *chart        // A; nil without a time series
func brokerLossChart(r *run.Result) *chart // B; nil when no broker left
func draw(c *chart) figure                 // a struct of strings for page.tmpl: the SVG's numbers and texts, and the empty panels
func bandTable(c *chart) table             // "The numbers behind this chart"

func wholeSeconds(pts []point, edges []float64) []point
func splitAtGaps(pts []point) [][]point
func thin(pts []point, from, to float64, columns int) []point
func niceStep(lo, hi float64) float64    // the smallest 1, 2 or 5 times a power of ten with at most 3 steps from lo to hi, both rounded outward
func clockStep(seconds float64) float64 // the smallest round step that fits at most 8 times
func axisNumber(v float64) string
func pos(v float64) string // a position, two decimals
```

**Rules that D6 leaves open:**
- A rate line goes through `wholeSeconds`, `splitAtGaps`, `thin`, in this order. Latency, lag and broker lines skip the first.
- The edges are the start and end of every band, and the first and last second of the series. Second `u` goes when an edge `b` has `u < b < u+1`. An edge on a full second drops nothing.
- The bands of A: `Started` to `WindowStart` shaded, `WindowStart` to `WindowEnd`; catch-up `BaselineStarted`, `Stopped`, `Rejoined`, `Ended`; broker loss `BaselineStarted` to `EndedAt`. A catch-up without `Stopped` or `Rejoined` ends its last band at `Ended` (C15). `stopped, not judged` goes from the last band to the last point, when the run isn't `complete` and more than 1 s is left.
- The y axis goes from the lowest of 0 and the data, rounded down to a step of `niceStep`, to the highest, rounded up. That is always 3 or 4 gridlines, both ends counted. Data that is 0 throughout has an axis from 0 to 1.
- Round steps of the x axis: 1, 2, 5, 10, 15 and 30 s, the same in minutes, 1, 2, 3, 6 and 12 h, then whole days.
- Chart text is 14 px at the full width of the column. The legend is in the panel's title row.
- An empty panel takes no room in the SVG. Under the chart stands its title and why, through the template `text`. When all panels are empty, as in the fixture `observe odd values`, there is no SVG, only these lines.
- An empty panel's reason, first match: the group has 0 members; the metric's description is in `Missing` of every endpoint; the error of the last failed read in the measured windows; C6.

- [ ] **Step 1: the fixture `mirror, every test, with a time series`** in `goldenFixtures()`. Brokers 1, 2 and 12. Rates asked: 1, 2, 5, 10. Steps of 5 s warmup and 20 s window that start 0.4 s after a full second: 1x and 2x pass, 5x fails, 3.5x is added and passes, 10x never ran. A pause and a burst. Catch-up of 65 s, then broker loss of 93 s, which starts 133 µs after catch-up ended, as in a real run: broker 12 leaves at 63 s, its bytes break off for 15 s, stay 0 for 10 s and come back. One point a second for `scheduled`, `acked`, `e2e_p99_ms`, `e2e_max_ms`, one every 5 s for the lag and the brokers, all from a formula of the index. The part seconds at each step's end have 40% of the rate. `steps.csv` and the series agree. Its page is under 200 kB. `TestMarkdownKeepsItsBytes` gets its copy.
- [ ] **Step 2: tests of the parts:**
  - `TestWholeSeconds`: points 10 to 20, edges 12.4 and 15: 12 is gone, 15 stays, and 10 and 20 are gone as first and last.
  - `TestSplitAtGaps`: at spacings 5, 5, 5, 7.5, 5 one line; with 7.6 two; a lone point between two gaps is a line of its own; one point; none.
  - `TestThin`: 10,000 points with one spike and one dip in 300 columns: both extremes stay, at most 600 points, every point is one of the input, times rise. A column with two points keeps both.
  - `TestAxis`: `niceStep` from 0 gives 0.1 for 0.3, 0.5 for 1, 5 for 7, 50 for 99 and for 100, 200,000 for 385,513 and 500,000 for 1.4 million, and 50 from -3 to 90; `axisNumber` gives `0`, `0.5`, `1,000`, `385,000`, `1.5M`; `clockStep` gives 2 s for 10 s, 15 s for 90 s, 2 min for 12 min, 15 min for 94 min and 6 h for 26 h. So there are at most 9 marks, wherever the axis starts.
- [ ] **Step 3: tests of the charts,** on the SVG that `parsePage` reads:
  - `TestChartOfZeros`: a lag of 0 throughout: the lowest gridline is `0`, the highest `1`, and the line lies at the bottom. A run whose latency has one point and nothing else has any: a dot, on an axis that starts and ends at one time. In both no `NaN` and no `Inf` in the page.
  - `TestChartClock`: a run from 23:58 to 00:04 on New Year's Eve: the first mark, and the first after midnight, have the date. Marks under a minute have seconds. Chart B's leave is `0 s`, and what is before it is negative.
  - `TestChartLimit`: p99 limit 100 with data to 90 and to 150: a dashed line at its place. With data to 7: no dashed line, D12's text in the panel's title row. No limit in the config, or observe mode: neither.
  - `TestChartBands`: the names and times on the fixture, and the gray bars of its pause and its burst; a run stopped 30 s into its third step ends in `stopped, not judged`; one stopped within 1 s doesn't. A name that doesn't fit is left out of the drawing and is in the folded table.
  - `TestChartGaps`: broker 12's line is two paths, not one; the other brokers are gray and have one legend entry; a series of 30 points has dots, one of 31 has none.
  - `TestChartEmptyPanel`: each of the four reasons, and C2's panel, as HTML and not in the SVG. A scrape error of 2,000 letters is whole. `observe odd values` has no SVG.
  - `TestChartNumbers`: a band's lowest and highest value in the folded table are those of the points in `timeseries.csv` within it, without the part seconds: 1x of the fixture has no value at 40% of its rate. The label of the SVG has the title and each series' range.
  - `TestPageStates` gets the captions: chart A with D12's two sentences, in observe mode C7's; chart B's; under each, D12's line for a phone.
- [ ] **Step 4:** run them, each fails on its assertion. Implement. Every product is `float64(x*y)`, every position goes through `pos`, no map is ranged over without sorted keys. No `math.Log10`, `math.Pow` or `math.Exp`: s390x has its own versions, and `make test-s390x` compares the golden page. `niceStep` walks up the powers with `math.Pow10`.
- [ ] **Step 5: the browser.** The new fixture joins `TestSmokeGoodPages`, with both charts. `paper` also asks for the last label of the x axis and the right-hand text of a panel. A bad page without the print rule that ends the minimum width: red for `paper` alone, because those two texts are cut.
- [ ] **Step 6: mutation rows,** each KILLED: the gap factor 1.5 to 100; the mean in place of the two extremes; the part seconds kept; an off-axis limit drawn at the edge; the empty axis from 0 to 0; one decimal more in `pos`; `Local()` for `UTC()` on the axis; the band after a stop dropped; the reasons of an empty panel in another order.
- [ ] **Step 7:** `make check` and `make html-smoke` exit 0. Commit: `report: the run over time and the broker loss as charts`

### Task 5: Writing it

**Files:**
- Modify: `internal/report/report.go` (`Files`, `Write`, `render`'s caller, the package comment), `rebuild.go` (`safeRender` adds the page; `render` keeps its six files, because the page needs them), `markdown.go:275`, `internal/config/config.go` (`applyDefaults`, `Unsupported`), `schema/understudy.schema.json:531`, `cmd/understudy/main.go` (`launch`, and the comment at `:45`)
- Create: `internal/report/latest.go`, `internal/report/testdata/page/mirror-every-test-with-a-time-series.html`
- Test: `rebuild_test.go`, `report_test.go`, `page_test.go`, create `latest_test.go`; `internal/config/config_test.go`, `schema_test.go`; `cmd/understudy/main_test.go`; the callers of `Write`: `writeFixture` (`rebuild_test.go:161`), `TestWriteProducesEveryFile` (`report_test.go:1303`), `resultsFolder` (`main_test.go:32`), and in `internal/run/rebuild_integration_test.go`, `sasl_integration_test.go` and `internal/rerun/rerun_integration_test.go`
- Modify: `testdata/mutations/html.tsv`, `config.tsv:73` (goes, with the refusal it tests), `report-rebuild.tsv:39-40` (check, repoint)

**Interfaces:**
- Consumes: `page`, `render`.
- Produces:
  - `Files` ends with `report.html`: eight names. The old last line of `report.md` keeps its seven.
  - `func Write(dir string, r *run.Result) ([]string, error)`: the names it wrote, in the order of `Files`. Only the files that `r.Config.Output.Formats` asks for, and always `run.json`. No list means all.
  - `type PageError struct{ Path string; Err error }`, with `Error()` as in D12 from the path on. `Write` returns it as `*PageError`, with the names of the files it did write, when the page panics, its template fails, or its file can't be written.
  - `var makePage = page`: the seam that a test replaces.
  - `func Latest(outputDir, runID string) error`: D10. The error has no path in it.

- [ ] **Step 1: `TestFormats`** in `internal/report`, through `Write`:

| `formats` | Written | Last line of `report.md` |
|---|---|---|
| none recorded | all 8 | `Files: run.json, summary.csv, steps.csv, timeseries.csv, hardware.csv, tunings.csv, report.md.` |
| all four | all 8 | `Files the run wrote: ` and the 8 names |
| `[html]` | `run.json`, `report.html` | `Files the run wrote: run.json, report.html.`, read from the page's download |
| `[md]` | `run.json`, `report.md` | `Files the run wrote: run.json, report.md.` |
| `[csv]` | `run.json` and the five | not written |
| `[json]` | `run.json` | not written |
| `[html, md]` | `run.json`, `report.md`, `report.html` | `Files the run wrote: run.json, report.md, report.html.` |

  For each: the folder holds exactly these files, the returned names are the same, and after `Rebuild` it holds all eight.
- [ ] **Step 2: config.** `TestFormatsDefault`: no `output`, no list and `formats: []` all load as `[html, md, json, csv]`; `[md]` stays; all four have the same test hash. `TestUnsupported` wants no line on `output.formats`. In `schema_test.go` the exception for `output.formats` goes. The schema's `formats` gets D12's description.
- [ ] **Step 3: `TestWriteWhenThePageFails`,** with `makePage` replaced by one that panics and one that returns an error, and with a folder at `report.html`. Each, without a list of formats: seven names, seven files on disk with the right bytes, a `*PageError` whose text is D12's. In the same three cases `Rebuild` of a folder with only `run.json` returns an error and writes nothing (the third case: it writes the other six and names `report.html`, as `TestRebuildNamesTheFileItFailedOn` does for `tunings.csv`).
- [ ] **Step 4: `TestLatest`:** nothing there; a link to an older run; a link to a folder that is gone; a folder; a file. The first three end as a link whose target is the bare run ID, and `latest/run.json` opens. The last two return `it exists and isn't a link`, and what was there is unchanged. An output folder that doesn't exist returns an error. No case leaves another name behind. A folder that can't be written isn't used, because `make test-s390x` runs as root.
- [ ] **Step 5: the golden tests.**
  - `derivedFiles` ends with `report.html`. `TestRebuildsSchema12FoldersByteForByte` wants `same` for six and `written` for the page, and compares the seven stored files: `sameBytes(t, Files, …)` and `removeDerived` would stop at the `report.html` that these folders don't have. For the case `run.json` alone it copies that one file, and wants every file `written`.
  - `TestRenderCoversEveryDerivedFile` compares `Derived()` with what `safeRender` returns, not `render`. The two rows at `report-rebuild.tsv:39-40` still name it and are still KILLED.
  - `TestRebuildStates` has a list of its own: it ends with `{"report.html", Same}`.
  - `TestGoldenPage`: the page of task 4's fixture equals the stored file, byte for byte. The message says how to write it anew (`UNDERSTUDY_GOLDEN_OUT`) and that this belongs into the commit that changes the look.
  - `TestReportRebuildsAFolder` gets the line `  report.html     same`. `TestRerunWritesANewFolderAndLeavesTheOriginal` wants `(8 files)`.
- [ ] **Step 6: the command,** in `main_test.go`:
  - `TestRunWhenThePageFails`, with a folder at `<out>/r1/report.html`. For a complete run exit 1, for a stopped one 3, for a no-loss fail 1. Each time stdout has `results in <out>/r1/ (7 files)` and the verdict, `latest` points at `r1`, and stderr starts with `understudy: writing results: <out>/r1/report.html: can't make the page (`.
  - `TestRunCountsItsFiles`: `[json]` prints `(1 file)`, `[html]` prints `(2 files)`.
  - `TestRunMovesLatest`, for `run` and `rerun`, and for a run that failed preflight. With a file called `latest`: exit 0, and stderr is `understudy: <out>/latest not updated: it exists and isn't a link` and nothing else.
  - `TestReportThroughLatest`: `report <out>/latest` exits 0, its first line names the path as typed, and `latest` is still a link.
- [ ] **Step 7:** run them, each fails on its assertion. Implement. `Write`'s order: `run.json`, the CSVs, `report.md`, then the page under a recover. `launch`: results line, verdicts, `Latest`, the page's error, then the exit code: `launch`'s switch moves as it is into `func exitCode(r *zrun.Result, err error, stderr io.Writer) int`, and a page error turns 0 into 1. Any other write error stops as today.
- [ ] **Step 8: the live tests** compile (`make vet`), and the controller runs them. `sasl_integration_test.go` decodes the page's downloads and looks for the password in them too. That the scan sees something is shown by `SCRAM-SHA-512` in the decoded `tunings.csv`.
- [ ] **Step 9: mutation rows,** each KILLED: `run.json` only when listed; `Rebuild` following the list; the recover dropped; the page made before `report.md` is written; a page error returned before the verdicts; the run's own code replaced by 1; the check for a non-link dropped; `Latest`'s error changing the exit code; an absolute target; the default list without `csv`; `(1 files)`. `config.tsv:73` is gone, and no other row is.
- [ ] **Step 10:** `make check` and `make html-smoke` exit 0. Commit: `report: write report.html, follow output.formats, move results/latest`

### Task 6: Docs, pictures, proof

**Files:**
- Modify: `README.md:11`, `:120-122`, `:140-142`; `STATUS.md:7`, `:31`, `:42`, `:67`; `docs/comparison.md:43`; `examples/understudy.yaml:85`; `docs/superpowers/specs/2026-12-29-html-report-design.md` (the changes C1 to C13, where they belong)

**Interfaces:**
- Consumes: the built binary. No symbol.

- [ ] **Step 1: `README.md`.** `:11` loses `the HTML report (…);`, the brackets included. Step 5 of the quick start is `# 5. Open the report (on Linux: xdg-open)` and the command. `:140` is D13's text. `:142` says `rebuilds the reports and CSVs from it`. After the table: ``` `output.formats` picks which of these files a run writes: `html`, `md`, `csv` (all five) or `json`. `run.json` is always written, because `understudy report` and `understudy rerun` read it. `results/latest` links to the newest run. ```
- [ ] **Step 2: `STATUS.md`, `docs/comparison.md`, the example.** `:7` says `The TUI isn't built yet`. `:31` starts `Output is report.html, report.md, run.json and CSVs`, with the backticks of today. `:42` says that `report` also writes `report.html`, and adds it to folders of schema 12 and 13. `:67` and `docs/comparison.md:43` name the TUI only. In the example, above `formats`: `# what a run writes; run.json always, because report and rerun read it`.
- [ ] **Step 3: look for what is left:** `git grep -niE "html report|report\.html|results/latest|isn't built|7 files" -- README.md STATUS.md docs lab examples schema cmd internal`. Judge each hit and list it. `understudy validate -c examples/understudy.yaml` names `flink` and nothing about `formats`: paste it.
- [ ] **Step 4: the pictures** for the pull request: `HTML_SMOKE_PICTURES=<absolute folder> make html-smoke`. Look at every one, light and dark, wide and on a phone. They aren't committed.
- [ ] **Step 5: the proof with the built binary.** The lab is up and yours alone. `make build`, then one `mirror` run with all four tests and short steps, as `lab/README.md` describes. Paste:
  - the results line with `(8 files)`, the verdicts, `ls -l results`, and `ls -l results/latest/`;
  - the answer to `open results/latest/report.html`: what is on the first screen, and whether the numbers of keep-up's row and of the steps table are those of `report.md`;
  - `bin/understudy report results/latest`: seven times `same`;
  - `bin/understudy report` on a **copy** of a folder of schema 12 from the maintainer: `report.html` `written`, six times what a build of `26b7821` says on another copy;
  - a run stopped with Ctrl-C in its second step: the banner, `Not run` in the ladder, exit 3.
- [ ] **Step 6:** `make check` and `make html-smoke` exit 0. Commit: `docs: the HTML report, output.formats and results/latest`

**Before the pull request, by the controller:** `make test-s390x` and `make test-darwin-amd64` (the golden page on two more architectures), `make it-aio` (the password in the downloads, the rebuild on real runs), the first CI run of `make html-smoke`. The pull request's text says what D1 changes for a config with `[md]` alone.
