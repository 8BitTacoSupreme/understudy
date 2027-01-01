# The HTML report: `report.html`, and `output.formats`

Status: settled, 2026-12-29, after a check with a prototype. Roadmap row 6.5 and decision 8 (the look is ours). A decision marked **call** is the controller's, with its cost if it is wrong. Code is cited at 89067c3. The wrong statements in `report.md` were corrected first, in a change of their own (#29), so both files can share one text. The plan amended this spec in 15 small points, C1 to C15 in `docs/superpowers/plans/2026-12-29-html-report.md`, "Where this plan differs from the spec". They are worked into the text below.

## Why

A run ends in a verdict that somebody has to take to a change board. Today that is `report.md`: a keep-up table of 16 columns, no picture of what happened when, and nothing for a test that was left out. The README promises one file that opens anywhere (`README.md:140`), and its quick start opens `results/latest/report.html` (`:122`). Neither exists. In `output.formats`, `html` is refused and the other values do nothing.

Success: after a run, `open results/latest/report.html` shows, before any scrolling on a computer and within two screens on a phone, whether the run finished and what each of the four tests said. The file works offline, from a mail or a USB stick. The Markdown and the five CSVs can be saved out of it.

## Goals

- `report.html`: one file with verdicts, charts, every table and six downloads. It loads nothing and runs no script.
- The same facts as `report.md`, never a different number or verdict.
- `output.formats` decides which files a run writes.
- `understudy report <dir>` writes the page for every folder it can rebuild, byte for byte the same each time.
- `results/latest`.

## Non-goals

- A new `run.json` field or schema (13 stays), or a new dependency.
- An overall verdict: the data has none, and the page makes none up.
- A theme switch, filters, zoom, a comparison of two runs, a "download all" button.
- Charts of broker and host metrics over time. Their values per step are in the tables, their series in `timeseries.csv`.
- Values under the pointer, and a chart of its own for catch-up. The prototype had both. The first took more room than the rest of the page's own content and gave no value at most places; the second repeated chart A's third panel.

## Anti-goals (failure even if it technically works)

- **A page that says something `report.md` contradicts in a number or a verdict.**
- **A line drawn across missing data, or a 0 where nothing was measured.**
- **Text from a config, a broker or an exporter that becomes markup.**
- **A fault in the page that costs a run its other files** (D9).
- **An old folder whose seven existing files change** because of this slice. Two exceptions, each made in a commit of its own, and both in `report.md` under `## Keep-up`. A run whose `keep_up.verdict` is empty loses the bare `****`; the empty code block under its `## Verdict` stays. And a run with a ladder that sent no record says `Nothing was replayed from <topics> (cluster <name>) into <topics>: the run sent no record.` in place of `Replayed …` or `Tailed …` and the sentences after it (the arrival rate, conditions, the reader's connections, the source on the target cluster). It sent none when no step's `send.sent` and no `sent` of source `replay` in `timeseries` is above 0: the session didn't open, a signal came before the first send, the steps couldn't read the source, or every record was too large to send. Most of those sentences were untrue of such a run. There is one more: a shadow run that ran to its end while its source topics stayed quiet, which preflight only warns of. All of them were true of that one, and its `report.md` loses them too; the arrival rate is still in its preflight table, the connections are in `steps.csv`, and the conditions in `run.json`. Nothing but the text of a step's reasons tells such a run from one whose steps couldn't read the source.

## Approaches

1. **Shared tables, two renderers (picked).** Each table of `report.md` gets one function that returns its cells as plain text. The Markdown renderer adds `|`; the page's template puts the same cells in HTML. A number is formatted once, so the two can't differ. Cost: most cells of `markdown.go` move into functions, and stored copies have to prove that no byte of `report.md` moved.
2. **A second renderer straight from `run.Result`.** Less to move. But the rules for "not measured" live only inside `markdown.go` (`:498-559`, for example), and many fields are 0 when a phase never ran. A second copy would drift. Rejected.
3. **Turn `report.md` into HTML.** The least code. Tried in the recon: an error text with line breaks put its own "Verdict" above the real one, and a `<script>` text went through unchanged. It also keeps the 16 columns. Rejected.

Smaller choices, tried on one Mac:

| Choice | Picked | Why not the other |
|---|---|---|
| Script | none | Charts, dark mode, folding and downloads all work with HTML and CSS. A page that can't run script is safer to open and to mail. |
| Downloads | `data:` links | They gave the right bytes in Chrome, Firefox and WebKit with scripts off. A script's Blob needs scripts. |
| Packing with gzip | no | It needs script. And Go 1.27's release notes say it may pack differently, which would break "byte for byte". |

## Design

### D1. What `output.formats` means

| Value | A run writes |
|---|---|
| `html` | `report.html` |
| `md` | `report.md` |
| `csv` | the five CSV files |
| `json` | `run.json` |

- **`run.json` is always written, listed or not,** because `report` and `rerun` read nothing else. **Call:** a list without `json` isn't refused: such a config runs today. Cost: a user who leaves `json` out still gets the file. The schema and the README say so.
- No list, or an empty one, means all four. `Load` fills them in, so `run.json` records what the run was asked for. `output` isn't in the test hash (`config.go:1190`), so no hash changes.
- `report.html` holds the Markdown and the CSVs even when `formats` leaves them out: it is one complete file.
- The refusal `output.formats: html is not built yet` goes.

**Configs that exist.** No list: one more file. `[md, json, csv]`: no page, as asked. `[md]` alone gets two files, where it got seven until now. That is the point of the setting, and the release notes say it.

### D2. `report`, `rerun` and old folders

- **`understudy report <dir>` writes all seven derived files, whatever the run's `formats` were.** **Call:** `formats` says what a run writes; `report` is a request for the report. So `[json]` keeps a CI folder small, and `report` makes the page when somebody wants it. Cost: in a folder made with `[html]` it adds six files.
- **An old folder of schema 12 or 13 gets a `report.html`: state `written`.** Its other files stay `same`, as far as they are today, but for the `report.md` of a run with an empty keep-up verdict or one that sent nothing (anti-goals), which says `updated`. Schemas 1 to 11 are still refused and get no page.
- **Byte for byte** covers the page too, for the build that wrote it, on any machine and in any time zone. So the page holds no "made at" time and no version but the run's own. A later build may draw it differently and then says `updated`.
- **`rerun`** needs only `run.json`, as today, and takes `output` from the current config file (`rerun.go:153`).
- **`report.md`'s last line** names the files (`markdown.go:265`). With no recorded list, so for every run before this slice, it stays as it is: seven names. With a list it reads `Files the run wrote: run.json, report.md, report.html.`, from that list.

### D3. Where the page's facts come from

- `internal/report` gets one function per table: about the run, headline, keep-up steps, conditions, catch-up, broker-loss timeline and measures, observed groups, preflight, brokers, nodes, hardware, tunings, gaps. Each returns plain, unescaped text. A distribution comes as separate values, and `report.md` joins them with ` / `. The prose that both files use becomes shared text as well.
- **Facts only the page has** come from `run.json`: start and end, tests that were off, the recorded window, records per second per step, D5's limits, no-loss's counts, and the charts.
- **The fixed limits are the exception.** Request handlers at least 20% idle, 99% of records acknowledged, no under-replicated partition, ISR shrink or produce error: these are fixed in `internal/run/keepup.go` (from `:113`), not in `run.json`. The page takes them from there: `internal/run/limits.go` returns those that are a number, because the constants aren't exported. The three that are "none at all" have no number to return. **Call:** the constants haven't changed since keep-up was written (0b647af), so they hold for every folder this build can read. A test pins the values and says that a change needs a new schema version. Cost: whoever changes one later has that extra step.
- **No window was measured** when a ladder has no finished step, when `window_end` is zero, or when the window ends where it starts. One function, `unmeasured`, says so for both files. Then no file says that every read succeeded.
- Counts that only the page shows are written with `run.Thousands`. Shared text stays as `report.md` has it. D5's table is the exception: its counts have no separators, like the cells of `report.md` beside them.

### D4. The page, top to bottom

One column, left-aligned, 960 px wide at most. A section with nothing to show is left out, except where the table says otherwise.

| | Section | Holds | Chart |
|---|---|---|---|
| 1 | Header | test name, cluster and tag, date and times in UTC, "Rerun of" | |
| 2 | Banner | only when the run didn't complete | |
| 3 | **Verdict** | always four rows: test, state, sentence, the question it answers. Keep-up's row holds the ladder. Then the links to the sections | |
| 4 | Before you rely on this run | only what applies | |
| 5 | Keep-up | distance to the limits, steps, why a step didn't pass, conditions; folded: latency in detail, Understudy's own load, its consumer | bars |
| | or What was measured | observe mode, or the minute before a broker loss without a ladder | |
| 6 | The run over time | | **A** |
| 7 | Catch-up | measures, the "best case" sentence beside them | |
| 8 | Broker loss | timeline and measures; no timeline when no broker left | **B** |
| 9 | No loss | the counts, only when something was acknowledged or found | |
| 10 | Observed groups | "reported, not judged" | |
| 11 | Brokers and nodes | brokers as two tables, load and health, in place of one with 14 columns; then nodes | |
| 12 | Preflight | failed and warned checks open, passed ones folded with their count | |
| 13 | Settings, hardware | folded | |
| 14 | Gaps and notes | always; notes are never folded, because the data can't tell a warning from an explanation | |
| 15 | About this run | the window's times and length, IDs, hashes, versions, the command that repeats it | |
| 16 | Files | the six downloads | |

- **The ladder** is the page's one strong element: every rate in rising order, each with a coloured bar, a sign, a word and its records per second, below 10 with two digits (`0.45`): a slow step isn't one that did nothing. Rates that were asked for and never ran read "Not run". So a run stopped at 2x can't pass for one that proved 5x, and a 1x that failed under a pass at 0.5x is visible.
- **States** always have a sign and a word: Pass, Fail, Degraded, Inconclusive, Not run, Off. Keep-up has no status field, so its word comes from the mark its sentence starts with (✅ Pass, ❌ Fail, ⚠️ Inconclusive). The page draws its own signs and leaves the emoji out, because not every machine has them. A sentence with no known mark is shown whole, without a word.
- **Steps** are in order of rate, not in the order they ran, and are named by rate. Their number stays in the folded tables, for the CSVs.
- **A fact that `run.json` doesn't hold is left out, never guessed:** no start time, no date; no p99 limit, no limit row and no dashed line; no rates, only the steps that ran. A test without an `enabled` flag and without a result reads `Not recorded`. A missing fact is never an error: all 12 golden folders of schema 12 lack some.
- **With no finished step the word is Not run,** whatever mark keep-up's sentence has. The sentence stays. An empty sentence counts as no result.

### D5. Distance to the limits

For the highest rate that passed; left out when none did.

| Check | Measured (example) | Limit | Bar |
|---|---|---|---|
| End-to-end latency, p99 | `7.23 ms` | `at most 100 ms` | p99 / limit |
| Request handlers idle, lowest broker | `98.8%` | `at least 20%` | (1 − idle) / 0.8 |
| Records acknowledged, of those due | `1066667 of 1066667` | `at least 99%` | |
| Under-replicated partitions, highest broker | `0` | `none` | |
| ISR shrinks, highest broker | `0` | `none` | |
| Produce errors | `0` | `none` | |
| Consumer lag growth a minute, and lag at the end | `+1 (17000)` | `0, or a lag that one commit interval explains (17780)` | |

The bar is the share of the limit used, full at the limit. The last row is there when the group is on. A run whose bytes were counted has one more, after the records, and a line on it below the table: see D4 and D7 of the [record sizes' design](2026-12-29-record-sizes-design.md). Below the table:

- `The step also passed the checks on Understudy itself: 99% of the records sent on time, with a p99 delay of at most 1000 ms, and 99% of the acknowledged records read back.` With node metrics: `No host lost more than 5% of its CPU time to other machines.` With the group: `Its consumer group didn't rebalance.` The test that pins the fixed limits pins these too.
- When more were acknowledged than due: `A few records were acknowledged in this time that were due just before it.` (`keepup.go:86`: due counts by schedule, acknowledged by when it happened.)

**Call:** the table replaces a chart of latency by rate. In the real runs p99 is about 7 ms against a limit of 100 ms, so that chart is a flat line, and with one step it is a dot. Cost: a cluster that slows down step by step shows it in the steps table and in chart A only.

### D6. The charts

One Go function draws both, as SVG in the template.

| | A. The run over time | B. Broker loss |
|---|---|---|
| Shown when | the run has a time series | a broker left |
| X axis | UTC clock, first to last point | seconds from the leave, from 60 s before it (or the baseline's start) to the end. The latency counts in whole seconds, as the judge does: the second in which the broker left belongs to `broker 12 out`, and the one in which the measurement ended is left out. So the highest p99 from the leave on is the peak that the verdict names. The brokers' metrics have the exact time of their scrape |
| Panel 1 | **Records per second**: `due` (`replay` `scheduled`), `acknowledged` (`replay` `acked`). Observe: `read` (`observer` `records`) | **End-to-end latency, ms**: as A's |
| Panel 2 | **End-to-end latency, ms**: `p99` (`e2e_p99_ms`), `slowest record` (`e2e_max_ms`) | **Bytes in per second, by broker** (`bytes_in_per_sec`): the broker that left, and `other brokers` |
| Panel 3 | **Records the consumer is behind** (own group's `lag_records`), in every run that has a `consumer` in `run.json`. With 0 members it is empty and says so | |
| Dashed line | p99 limit; none in observe mode | p99 limit |
| Bands | each step by its rate, its warmup shaded; catch-up's `steady`, `consumer stopped` and `clearing`, each named in the drawing if its name fits, and when one of the three doesn't fit, one name over all of them, `catch-up` (the folded table keeps the three; a catch-up that ended early ends its last band at `Ended`, so none of its time looks like a step's); `broker loss`; after a stop, `stopped, not judged`. Thin gray bars on top: planned pauses and bursts | `steady 1x`, `broker 12 out` until the last full ISR, then `broker 12 back` |

Between panels 1 and 2 of chart A stands one of bytes per second: see D4 of the [record sizes' design](2026-12-29-record-sizes-design.md).

**Rules for both**

- **Two data colours.** Blue is the series that is judged or that the chart is about; gray is context. `due` is a wide gray line under the blue one. Any number of brokers fits, because only the one that left is blue. No chart has two y axes.
- **Gaps.** A line stops where two neighbouring points are more than 1.5 times that series' usual spacing (its median) apart. A point alone is a dot. **A second that a rate series lacks is a 0, and no gap,** between two whole seconds of one part: the engine keeps a second only when something happened in it, so in a missing one no record was due, acknowledged or read. A step and its warmup are one part, and so is all of a run in observe mode. Between two parts, before a part's first whole second and after its last, nothing is added: there the sending may not have started, or may have ended. In a real run the restarted broker's line breaks for 15 s, then stays at 0 while another broker takes its load: no table says that.
- **Many points.** The width is 300 columns. A column with more than two points keeps its lowest and its highest, in time order. So every corner of a line is a measured point, or the 0 of a second in which nothing happened, and no spike is lost. Never an average: a mean of p99s isn't a p99. A series of 30 points or fewer gets a dot at each. **The rate lines and the folded table leave out the seconds in which a step or a test phase starts or ends:** they aren't whole, and a rate that passed would seem to collapse at its end.
- **Y axis:** linear, from 0 (or below, when a shadow second is) to the next round step, 2 to 4 gridlines, `1,000` and `1.5M`, with 64 px of room. **Call:** not logarithmic, because many readers misread that. A limit that is off the axis is told in words at the panel's top right. Cost: a small change under a high spike looks flat.
- **X axis:** at most 9 marks at round steps, with seconds when the step is under a minute. The leave itself is `0 s`.
- **Legend** beside each panel's title, a line sample and a name. The dashed line's name has its value: `p99 limit, 100 ms`. No label lies on a line or on another label. A band's name is left out when it doesn't fit (catch-up's three: see Bands).
- **Text alternative:** the SVG is one image whose label has the title and each series' lowest and highest value. Under the chart, folded, `The numbers behind this chart`: one row per band, with times and each series' lowest and highest point, counted from all points.
- **A panel with no points** keeps its title and says why: `Nothing was measured here: <metric> wasn't in the brokers' metrics.`, or the error of the failed read, or `The consumer group was off.` (README: `the report marks those panels empty and says why`). When `run.json` holds none of the three: `Nothing was measured here.` The reason stands as HTML under the chart, not in the SVG: a scrape error can be long, and SVG text doesn't wrap.
- **Same bytes everywhere:** two decimals in every position, `float64(x*y)` around products, UTC, sorted keys.

### D7. Escaping and the content policy

- `html/template` escapes every value. Only two conversions to a safe type exist: the embedded style sheet, and the policy attribute with its hash. SVG goes through the template too, never as a ready string.
- Values come from `run.json`, not from Markdown cells, which already carry `\|`.
- Control and direction characters are written out, such as `\u202e`, in one pass over the finished page, so that no field can be forgotten. A NUL shows as the replacement sign, because `html/template` changes it first. Each run of right-to-left letters in HTML text is put in `<bdi>`, so it can't move the numbers beside it. The SVG and its `aria-label` hold no text from the data, and the tab's title can't hold an element. Free text wraps anywhere and nothing is cut. **Numbers, units and column headings never break;** a table that is too wide scrolls in its box. On a screen the headings of Record sizes are the one exception: see D4 of the [record sizes' design](2026-12-29-record-sizes-design.md). For paper see D11.
- Policy, right after the charset: `default-src 'none'; style-src 'sha256-…'; base-uri 'none'; form-action 'none'`. No `style="…"` attribute (the policy ignores them), no link that leaves the page.
- The page and its template are also well-formed XML: every tag closed, every attribute quoted. That lets Go's own parser check them (Tests).

### D8. Downloads and size

- Six links, `report.md` and the five CSVs, each with its size: `href="data:text/csv;charset=utf-8;base64,…"` and `download` with the fixed file name, never a name from the data. The bytes are those of the file on disk.
- **`run.json` isn't in the page.** It would add 8.6 MB to the 3.2 MB of the largest real folder, and the page says where it is.
- **A file over 32 MiB isn't put in;** the page says so in its place. WebKit saved 47 MiB and failed at 49 without an error. On a small cluster the longest run with default settings comes to about 28 MB (calculated).
- Sizes: the six files × 1.34, plus at most about 0.2 MB. The largest real folder gives about 3.2 MB in 26 ms, a run with default settings about 8 to 14 MB (calculated). There is no smaller variant: `formats: [html]` is one file, and `report.md` is the light one for a mail.

### D9. Writing it

- Order: `run.json`, the CSVs, `report.md`, then the page. **On a run the page is made last, under a recover.** If only the page fails, the other files are there: the run prints its results line and verdicts as always, moves `latest`, then prints the text in D12. It exits 1, or with the run's own code when that isn't 0.
- `report` renders everything before it writes anything, as today. An error in the page is a refusal.
- **The page is whole or not there.** It is written beside its place, as `.report.html-<pid>`, and then moved into it. When that stops midway, as on a full disk, a run's folder has no page, `report` leaves the old one as it was, and the file beside it is removed. A browser shows half a page as if it were all of it, and the page is the file most likely to fill the disk: for most runs it is the largest one that is derived, and the last one written.
- `<status>: results in <dir>/ (N files)` counts the files written, `(1 file)` for `[json]`.

### D10. `results/latest`

**Built here,** in about 20 lines. The quick start needs a line that can be pasted, and a run ID can't be known ahead. The other way out was to change the README to "open the folder the run printed".

- After the files are written, `run` and `rerun` point `<output.dir>/latest` at the new folder, whatever the run's status. It is a relative link, made under another name and moved into place.
- If something called `latest` is there and isn't a link, it is left alone. This needs its own check: in a trial, the move replaced a user's file without an error.
- A failure is one line on stderr and never changes the exit code: some network drives have no links.
- `report` doesn't touch it.
- **`report results/latest` and `rerun results/latest` follow the link once, before they read `run.json`.** A run that ends in the meantime moves the link, and its folder stays as it is: every file goes to, or comes from, the folder that was read first. The same holds for a user's own link to `results/latest`, from any folder and over any number of links. The first line names the folder as it was typed, an error the folder that the links lead to.
- **Call.** Cost: `results/*/run.json` in somebody's script now finds the newest run twice.

### D11. The look, and paper

- System fonts, one family; 34, 21, 17, 16 and 14 px; figures of equal width in tables. A fixed-width face only for IDs and the command. No cards, shadows, gradients, motion or capitals.
- Colours follow the reader's light or dark setting. All contrasts are calculated: text at least 5:1, lines at least 3:1, also on the shaded bands. Blue and gray stay apart for colour-blind readers (difference 16 or more, target 8).

| | Surface | Text | Second text | Rules | Bands | Blue | Gray | Good | Warning | Bad |
|---|---|---|---|---|---|---|---|---|---|---|
| Light | `#ffffff` | `#16202e` | `#55606f` | `#dde2e8` | `#eef1f5` | `#1a62c4` | `#828b99` | `#08762f` | `#8f5b00` | `#c02a2f` |
| Dark | `#141b26` | `#e8ecf2` | `#a4aebd` | `#313b4a` | `#1e2733` | `#559cf0` | `#6c7686` | `#4cc274` | `#e0a030` | `#f27d7d` |

- **Phone:** the verdict stacks; a long rate in the ladder, as `0.33333x`, moves its state to the right; a test that was off takes one line; under a chart, `Scroll sideways for the rest.`; wide tables and charts (680 px at least) scroll sideways inside their own box, which the keyboard can reach. The page itself never scrolls sideways.
- **Print:** light colours, folded parts open, a figure or a verdict row stays on one page, a heading stays with what follows it, charts and tables lose their minimum width (else their right end is cut off), a cell such as `240 to 420` may take two lines for the same reason, tables have smaller letters on narrow paper (A5, or A4 at 200%), a page number in the margin. No number breaks between its digits or loses some at the edge: a part of it can pass for another number. That holds on A4 and Letter at 100% and 200% and on A5 at 100%, not for A5 at 200%, nor for digits inside a long word, such as the ports in a list of listeners. Over midnight `From` and `To` behind a chart have dates, and a line may end after a hyphen: there a date is held together, its time goes below it, and on narrow paper that table has still smaller letters. A date inside a sentence can still break after a hyphen. The downloads are hidden and replaced by a line of text: otherwise their bytes go into the PDF (2.2 MB in a trial).

### D12. Texts

| Where | Text |
|---|---|
| Browser tab | `<test> on <cluster>, 22 December 07:12: Understudy report` |
| Header | `Tested on <cluster> (<tag>), 22 December 2026, 07:12 to 07:25 UTC. Rerun of <run ID>.` Without a tag, no brackets. Over midnight: `29 December 2026, 22:59, to 30 December, 00:33 UTC` |
| Banner, stopped | `This run stopped early.` + the reason + `Keep-up finished 2 of the 4 rates it was asked to test.` |
| Banner, a failed check | `This run didn't start: a check failed.` + the check's name and detail |
| Banner, failed later | `This run failed.` + the reason |
| Observe mode, in place of the four rows | `This run measured traffic that something else produced. It gives no verdict.` |
| Test that was off | `Off` · `Not part of this run.` |
| Test that was on, without a result | `Not run` · `The run ended before this test.` |
| Test that `run.json` doesn't tell about | `Not recorded` |
| The four questions | `Does the cluster keep up with your traffic, and with more?` · `After an outage, how fast can consumers catch up?` · `What do clients notice when a broker restarts?` · `Did every record arrive, once and in order?` |
| The first question, when the highest rate that passed is below 1x | `How much of your traffic does the cluster keep up with?` The word stays the sentence's: `Pass` beside the usual question would say that the cluster keeps up with all of it. |
| Under the ladder, mirror | `1x is the recorded traffic: 128,425 records in 3 min, from 2026-12-28 06:59:34 to 07:02:34 UTC.` |
| Under the ladder, shadow | `1x is the live traffic as it arrived. 2x sends each record twice.` |
| Before you rely on this run | `Understudy ran on the same machine as a broker. Don't compare these numbers with another platform's.` |
| | `Understudy was built from uncommitted code: no commit reproduces this result.` |
| | `The source topics are on the tested cluster, so reading them added load to it.` |
| | `End-to-end latency is reported only, not judged:` + the clock's detail |
| | `The steps had planned pauses, bursts or late sends.` |
| | `Preflight gave 1 warning.` / `2 warnings.` · `1 metric read failed while a step was measured.` / `3 metric reads failed …` · Without a ladder there is no step: `1 metric read failed while the traffic was measured.` / `3 metric reads failed …` |
| Limits | `How far from the limits at 5x` · `5x is the highest rate that passed.` |
| Steps | `Why 2x failed` · `Why 2x was inconclusive` |
| Below the steps | `p99: 99 of 100 records were at least this fast. End-to-end: from Understudy's send until its consumer had the record.` |
| Chart A | `Times are UTC. Not shaded: a step's measured time. Shaded: warmup, and the other tests. Where the latency line breaks, no record was read. Where another line breaks, nothing was measured. The first and last second of each part are left out of the rates: they aren't whole.` Then what "sent" means: see D7 of the [record sizes' design](2026-12-29-record-sizes-design.md). When the run has planned pauses or bursts, also: `Thin gray bars on top: planned pauses and bursts.` Observe mode: `Times are UTC. Where the latency line breaks, no record was read. Where another line breaks, nothing was measured. The first and last second are left out of the rates: they aren't whole.` |
| Chart A, when steps are judged | `One second over the limit doesn't fail a step: a step is judged on all records of its measured time together.` |
| Chart B | `Seconds from when broker 12 left. Where the latency line breaks, no record was read. Where a broker's line breaks, its metrics couldn't be read.` |
| Limit off the axis | `The p99 limit, 100 ms, is above this chart.` |
| What was measured, observe | `This is what the cluster did under the traffic it got. It isn't its capacity.` |
| What was measured, no ladder | `The minute at 1x before the broker loss.` · when none left: `The minute at 1x. No broker left.` |
| No window | `No window was measured.` |
| No node metrics | `No node metrics were configured.` |
| Passed checks | `15 checks passed` · `1 check passed` |
| Header over New Year | `31 December 2026, 22:59, to 1 January 2027, 00:33 UTC` |
| Banner, a status that this build doesn't know | `This run ended with the status <status>.` + the reason |
| Files | `These files are inside this page: they work without the results folder. run.json isn't: it stays in the folder, and understudy report and rerun need it.` |
| A file too large | `timeseries.csv is 41 MB, too large for this page. It is in the results folder. If it isn't, understudy report <folder> writes it.` |
| Files, on paper | `The Markdown and CSV files are in the HTML page.` |
| Page failed, stderr | `understudy: writing results: <dir>/report.html: can't make the page (<error>); the other files are written` |
| Link failed, stderr | `understudy: <dir>/latest not updated: <error>` · `…: it exists and isn't a link` |
| Schema, `formats` | `The files a run writes. html: report.html, with the Markdown and CSVs inside; md: report.md; csv: the five CSV files; json: run.json, which is always written, because understudy report and rerun read it. Left out or empty: all four.` |

Times, counts and rates above are examples.

**Each line of `Before you rely on this run` has its condition:** a broker on Understudy's own host; a build from uncommitted code; a replay whose source and target are one cluster; a clock that isn't trusted; steps with conditions; at least one preflight warning; at least one failed read while something was measured. Each has a text for one and for many.

### D13. Docs

- `README.md:11`: the HTML report and `results/latest` leave the "not built" list. `:120-122`: the note under step 5 goes; the comment says `on Linux: xdg-open`. `:140`: `The full report: verdicts, charts, every table, and the Markdown and CSVs as downloads. One file, opens anywhere, no server needed. It names your hosts and topics, as the folder does`. One sentence after the table says what `output.formats` does.
- `STATUS.md:7`, `:42`, `:67`, `docs/comparison.md:43`: the HTML report is built; the TUI isn't. `:42` says that `report` adds the page to folders of schema 12 and 13.
- `examples/understudy.yaml` keeps its list and gets a comment. It is still refused for `flink`.
- Also `STATUS.md:31` (the output's files), `README.md:142` (`report` rebuilds the reports and CSVs) and the package comment of `report.go`.

## Known limits

- A short catch-up in a long run is a narrow band in chart A. Its table has the numbers.
- A verdict's sentence writes counts without separators, as `report.md` does; the page's own counts have them, but for those in D5's table.
- A password written into a metrics URL shows in the page, as in `report.md` and `run.json` today. The page is the file most likely to be mailed on.
- A folder that an earlier build made with a `formats` list gets a changed last line in `report.md`. None of the 85 folders at hand has one.
- A cluster with 30 brokers and 6 steps gives tables of 180 rows.
- The downloads don't work in a copy that a browser saved as `.mhtml`: nothing happens on a click. They work in `report.html` itself.
- When all of a run's records lie in seconds that are left out, as with a few records minutes apart, the rates' panel says that nothing was measured. And when a step sends nothing at its start or its end, that part of its line is missing and isn't a 0: from the time series alone it can't be told from a sending that started late or stopped early.
- Not tried: Safari itself, Windows, Edge, phones, and printing outside Chrome, where folded parts may stay closed.

## Tests

Each unit test is seen failing first, then its mutant is KILLED (`testdata/mutations/html.tsv`).

**In `make check`, without Chrome.** The page is read with `encoding/xml` in strict mode. Tried: it accepts such a page, gives hostile text back unchanged, finds the six files equal to the originals, and refuses an unquoted `<img src=x>`.

| Test | Mutant |
|---|---|
| Every fixture's page is well-formed; only allowed elements and attributes; no `script`, `on…`, `style=`; every `href` is `#…` or a `data:` file; IDs are unique and every `#…` exists | a `<script>`; an outside link |
| The policy's hash is that of the style in the page | one changed byte of the style |
| The six downloads decode to the bytes on disk; over 32 MiB: the text, no link | two files swapped; the limit dropped |
| Every string of a `run.json` replaced by hostile text: no new element, and the text comes back. Strings that steer the layout (status, mode, kind, source and metric names, formats, isolation tag, and a cluster's name, which is a key of `config.clusters`) are replaced one at a time, all others together, times never. Of `generator_file` only the last path element is shown, as in `report.md` | a value turned into a safe type; the pass over control characters dropped |
| **No drift:** every cell the shared functions return, every verdict, reason and note is in the page's text. The test compares the plain cells; only the Markdown renderer adds marks. The exceptions are a list in the test, each with its reason | one row, one column or one section dropped from the template |
| `report.md` keeps its bytes: the 12 golden folders read `same` for six files and `written` for the page; and `report.md` of all 15 fixtures equals the copy that task 1 stored first, but for the two with an empty keep-up verdict, which also sent nothing (anti-goals) | any shared table's cell changed |
| A run that sent nothing says so in place of `Replayed …`: the session didn't open, stopped before the first send, a source that can't be read, only records too large, a shadow run on quiet topics; with one route and with two. One whose only sends are in a stopped step or a warmup keeps the sentence | the steps or the series not asked; the sentence left out |
| States and empty cases, a fixture each: passed, failed and inconclusive ladder; stopped at step 2 of 4; failed preflight; no window; observe; no ladder; no broker left; nothing acknowledged; shadow; every golden folder, with what it lacks left out | each condition inverted |
| Chart: scale, round steps, a gap, a lone point, 300 columns keeping both extremes, a limit on and off the axis, bands after a stop, each reason of an empty panel, the seconds that aren't whole | join across the gap; keep the mean; an off-axis limit drawn at the edge; the part seconds kept |
| A rate's missing seconds: a 0 in a pause, across a step's warmup and in observe mode; nothing between two parts, where a part's sending starts late, or for three records a minute apart | no zeros; zeros before the cut; zeros between the parts; the warmup a part of its own |
| Broker loss: the seconds of the leave and of the end count as the judge counts them, and the brokers' cells and the parts' times stay exact | the exact time for both; whole seconds for both |
| Fixed limits have today's values; the three limits that are `> 0` in `judge` have no constant, so a test runs `judge` at the limit and just over it | each value |
| Written, rebuilt, rebuilt in another time zone: equal bytes. One page is also kept as a golden file, for `make test-s390x` and `test-darwin-amd64` | `Local()` for `UTC()`; one decimal more |
| `formats`: each single value, none, empty, all: the files, the count, `report.md`'s last line; the hash doesn't move; `report` writes all seven | `run.json` made optional; `report` following the list |
| A panic and a template error in the page: on a run the other seven files are there and the error names `report.html`; the verdicts are printed, `latest` is moved and a stopped run still exits 3; `report` writes nothing | the recover dropped; the page rendered first |
| The page takes the place of the old one, whose own bytes don't change (a hard link still has them); nothing stays beside it when that fails; its mode is that of the files beside it, and an old page keeps its own | written in place; the file beside it not removed; another mode |
| `latest`: new, moved, a folder or a file in its place, a folder that can't be written | the check for a non-link dropped; the exit code changed |
| `latest` moves while `report` renders, also behind a user's own link to it, and while `rerun` reads its config: no file of the newer folder changes, and the ID and the hash are of one run | the link read again each time; only the first link followed |

- **New fixture:** a mirror run with all four tests, three brokers, a failed and an added step, a pause, and a time series from a fixed formula. Today's fixtures have next to no series.
- `config.tsv:73` goes with the refusal it tests. `report-rebuild.tsv:39-40` are checked and repointed. The `formats` exception in `schema_test.go:167` goes, because `Load` now fills the default.
- The live rebuild test loops over `report.Files` (`rebuild_integration_test.go:67`), so it covers the page on real runs. `sasl_integration_test.go:159` looks for the password in plain text and can't see into base64: it has to decode the downloads too.

**With Chrome: `make html-smoke`.** Go drives headless Chrome through a pipe, with no new dependency, in test files behind the build tag `chrome`. `make vet` gets that tag as well. No Chrome found is a **failure**, not a skip.

1. **First one bad page for each check,** each red for its own reason, and the test compares the name of the check: a picture without a policy (a local listener is hit); a picture with the policy (a request and a console message); a script with scripts on; a wrong style hash; a download with one changed byte; a box that is too wide; two labels that overlap; a rate of the ladder that lies on its state; a number that breaks over two lines; a heading that does; on paper, numbers that keep to one line where there is no room, numbers that break anywhere, a date that breaks after a hyphen, a number that breaks in a cell with words, one that breaks on wide paper alone, and one that breaks in one of its two places.
2. **Then the good ones** (all tests, all tests over midnight with megabytes a second, a run with a table of nodes, stopped, failed preflight, observe), opened from `file://` with scripts on, so that the policy is tested too:
   - every download is clicked, and its name and bytes match;
   - no console message, and no request but the page itself;
   - at 375 and 1280 px, in light and dark: the page doesn't scroll sideways, and no two labels of a chart overlap;
   - the PDF has, on A4, on A5 and on A4 at 200%, the text of every folded part, the last label of the x axis and the right-hand text of a panel, and none of the embedded files;
   - on the same paper every number and date in a cell, but for IDs and hashes, is whole at least as often as the tables have it.
3. With a folder given, it saves the pictures for the pull request. They come from fixtures: a real page names hosts and addresses.

CI runs it as a step of its own after `make check`. **Call:** `ubuntu-latest` lists Chrome, but nobody has tried it there. If it can't run there, it becomes a local gate, and `ci.yml` says so, as it does for the live tests.

## Tasks

Each ends with green tests of its own.

1. **Shared tables.** First store today's `report.md` of all fixtures. Then move `markdown.go`'s cells and prose into functions. No byte of any output changes, but for the exceptions under Anti-goals, each in a commit of its own.
2. **The page without charts.** Template, style, sections, texts, escaping, policy, downloads, print and phone rules. `page(r, files)` returns bytes; nothing calls it yet. Needs 1.
3. **Chrome.** The driver, the bad pages, `make html-smoke`, the CI step. It comes this early because five of the check's findings showed only in a browser. Needs 2.
4. **The charts.** The chart function, the fixture with a time series, both charts in the page, their smoke checks. Needs 2 and 3.
5. **Writing it.** `Files`, `Write`, `Rebuild`, `formats`, the refusal, the count, `report.md`'s last line, the golden tests, `results/latest`, a page that fails. Needs 2.
6. **Docs** (D13), the pictures for the pull request, and the proof with the built binary: one real run, `open results/latest/report.html`, then `report` on it and on a copy of an old folder. Needs 5.

**Call:** all six go in one pull request, task 1 as its own commit. Cost: a larger diff to read.

## Left to the builder

- Names and files in `internal/report`. The order of columns. Spacing.
- How the golden page is refreshed when the look changes on purpose. It is one commit with the change, never automatic.
- The prototype driver from the recon (251 lines) can be the start of task 3.

## Follow-ups (not in this slice)

1. **Passwords in metrics URLs:** refuse or mask them. Open for the maintainer.
2. **CSV cells that start with `=`,** which a spreadsheet may run.
3. **The Go version.** `go.mod` says 1.26.0, and later releases fix `html/template`. This template avoids the three cases that were read; two releases' fixes weren't.
