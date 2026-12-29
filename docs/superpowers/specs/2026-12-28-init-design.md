# `understudy init` (M6 slice 6.4)

Amended 2026-12-28 (`2026-12-28-broker-loss-no-loss-design.md`, D9): the maintainer answered D10's two wording questions, on README:110 and on the first line of `examples/understudy.yaml`.

## Intent

The README promises a wizard: "`understudy init` writes the config for you". Today the first step of the quick start is to copy a lab file and edit it. The user is a Kafka platform engineer with a cluster of thousands of topics, TLS and SASL, ACLs that hide part of it, and often only a jump host. README:32 says what they know: "If you know your batch windows and month-end peaks, you know enough."

Success: they answer about fifteen questions and get a commented `understudy.yaml` that `understudy validate` accepts and `understudy preflight` can run, with the topic's real peak as the window. A script that pipes the same answers in goes through the same code.

## What exists (recon on 0ad2c4f; notes in `/Volumes/Sidecar/understudy-sdd/s64/research/`)

- The smallest valid mirror file: `version`, `name`, `source.mode`, one topic with `replayAs`, a window, one cluster with `bootstrap` and `security`, `target.cluster` and one `allowClusterIds`. `validate` also wants `metrics.prometheus` on the target.
- The window may last at most `stepMinutes` × the lowest multiple, 20 minutes at the defaults. Only preflight checks that (`Schedule.CheckSameTraffic`).
- `kconn.Opts`, `kadmin.Describe`, `replay.WindowOffsets`, `scrape.Fetch`, `window.BrokerCoverage`, `config.Load` and `Config.Unsupported` can be used as they are. Nothing lists topics, samples offsets, recognises mirrors or writes YAML.
- `ListOffsetsAfterMilli(T)` gives each partition's first offset stamped at or after T, and the end offset when there is none. `WindowOffsets` uses the same call, so a count made from it is the run's own count.
- `replayAs` topics must exist already; creating them is the operator's job (ADR-0004). Understudy never writes to the source cluster (README, Safety).

## Goals

- Discover: topics with partitions and replication factor, the live cluster ID, the peak window, which broker each metrics endpoint is, mirror topics where there is proof.
- Ask for the rest, and only for the rest.
- One written file that this build runs, with a comment on every choice the wizard made and on the defaults a user is likely to change.

## Non-goals

- Shadow and observe files. The file's comments point to the README.
- A second cluster. The file has a commented `source.cluster` block.
- Creating topics, or any other change to a cluster.
- Running preflight. It is the quick start's own next step.
- Editing or merging an existing file.
- Finding clusters. A bootstrap address has to be typed.
- Confluent Cloud: a target needs a Prometheus endpoint, so it can't be one yet.
- Cluster Linking over the Kafka protocol. `kafka-mirrors` uses Confluent-only calls that we found no public document for, and franz-go doesn't have them.

## Anti-goals (failure even if it technically works)

- **A password that init read, on the screen or in the file; or an answer to a password-variable question on the screen.** The file gets that answer only as `passwordEnv`, and only after init found that variable set. (The terminal itself echoes what is typed, and init can't know that a user name is really a password.)
- **An allow-list nobody agreed to.** The production guard would then approve whatever cluster the wizard happened to reach.
- **A file that looks ready and isn't.** If anything is left to do before a run can pass a step, init lists it and exits 1.
- **A topic called a mirror on a guess,** or called "not a mirror" when nobody looked.
- **A peak that is an artefact:** a partly filled bucket, a record stamped ahead of its neighbours, the start of retention.
- **Overwriting a file** someone has edited.

## Approaches

1. **Plain questions on stdin, one answer a line, the same on a terminal and through a pipe (picked).** It needs no dependency, works over any SSH session, and the roadmap's known answer, scripted input, is the same code path the user takes. Cost: no arrow keys and no menus.
2. **A full-screen form (bubbletea).** Slice 6.6 brings bubbletea. It would need a second path for scripts, so the tested path wouldn't be the used one. Rejected.
3. **Flags for everything, no questions.** Good for scripts and useless as the "wizard" the README promises. Rejected; a pipe covers scripts.

For the peak: **every 5-minute boundary (picked)** against a two-stage search (20-minute cells, then the best three filled in). The full grid is exact, is what the roadmap says, and is less code. It costs 289 calls for a day and 2,017 for a week. Each is one request per broker, or two, one after the other, when a partition has no record that late. So each millisecond of round trip adds 2 to 4 s to a week. The two-stage search costs 523 for a week, and in 4% of synthetic weeks its window held under 95% of the true peak. The build's first task times a week's search on the lab, on a planted topic of 50 partitions with seven days of records, and checks that it made 2,017 calls. Above 60 s, a new ruling is needed. (Measured on the lab, 2026-12-28: 1.0 s, over loopback and with the log in memory.)

## Design

Every decision is the controller's call under the roadmap's standing approval, except where the roadmap is named.

### D1. The command

- `understudy init [-c FILE]`. FILE defaults to `understudy.yaml`, as everywhere. A positional argument is a usage error, exit 2.
- Before the first question: an existing FILE is refused (the message says to name another with `-c`; there is no `--force`), and so is a folder that doesn't exist or can't be written to, checked by creating and removing a temporary file.
- **Exit 0 only when the file is written and nothing is left to do.** Exit 1 otherwise, and the last line says which it was: `wrote FILE; N things left to do`, or `nothing written`.
- Ctrl-C ends it as any program. Nothing is written before the last answer, so nothing is left behind.

### D2. Questions and answers

- One shared reader for the whole wizard. Prompts and findings go to stdout, errors to stderr.
- **A question may depend on earlier answers, never on what the cluster said.** Otherwise a script's lines shift when the cluster changes.
- An empty line takes the default, shown in brackets. `-` means "none" where a default is shown and none is allowed. A question without a default asks again.
- **A bad answer** is asked again on a terminal, with the reason. Through a pipe init names the question and the reason, writes nothing and exits 1, because asking again would eat the next answer. The same for input that ends early.
- An answer that holds `${` is refused, because `Load` expands `${VAR}`. So is one that isn't printable UTF-8, and a URL or endpoint that holds an `@`, because it can carry a password.
- "A terminal" is a termios read of stdin. `run.Terminal` won't do: it changes signal handling and is nil in the background. Input that ends also ends init on a terminal.
- An error may name the topic, address or endpoint it is about. An answer to a password-variable question is never repeated.

The questions, in order. Those in italics are asked only after certain earlier answers.

| # | Question | Default |
|---|---|---|
| 1 | Bootstrap servers of the cluster to test, which will receive the load | none |
| 2 | Security protocol (`PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL`) | `SASL_SSL` |
| 3–5 | *SASL:* mechanism (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`), user name, the environment variable that holds the password (for example `UNDERSTUDY_PASSWORD`) | `SCRAM-SHA-512`, none, none |
| 6–8 | *TLS:* CA file (empty: the system's), client certificate file (empty: none), *its key file* | empty |
| 9 | May Understudy send load to this cluster? Shows its ID, brokers and topic count | no |
| 10 | Is it a production cluster? | yes |
| 11 | A short name for it | none |
| 12–14 | Cluster Linking: the brokers' REST Admin API URL (empty: skip), *user (empty: none), the variable that holds its password* | empty |
| 15 | Topics to replay, by exact name, comma-separated; or part of a name to search | none |
| 16 | *For each topic:* the topic to replay it into | none |
| 17 | Where to look for the peak: a number of days back (1 to 31), a day (`2026-11-30`, in UTC), or the peak's start (`2026-11-30T21:00:00Z`) | 7 |
| 18 | The brokers' Prometheus endpoints, comma-separated, or `:PORT` for that port on every broker; empty: none yet | empty |
| 19 | A name for this test | none |

- **The password** is read from the variable at once. At question 5 an unset variable ends init, on a terminal too, because a running process can't see a later `export`: "that variable isn't set: export it and start again". The answer isn't repeated, because people type the password here, and a password can look like a variable name. At question 14 it is a bad answer, and an empty line skips the REST check.
- **Files at 6 to 8:** a leading `~/` is expanded, and each file is read at its own question.
- **Question 9** fills `target.allowClusterIds`. On a terminal it takes `yes` or the cluster's ID. **Through a pipe it takes only the ID,** and one that isn't the live cluster's is refused, as `--confirm-target` does: a script's `yes` would approve whatever answered. Anything else ends init with nothing written.
- **Question 10:** `no` writes `production: false`. The default leaves it true, as the README's Safety section says.
- **Search at 15.** An answer that is not a visible topic's exact name is a search: init lists the matches, at most 20 and the total, and asks again. On a terminal only; through a pipe an unknown name is a bad answer. In a comma-separated answer every name must be exact. Topics are never picked by number, because numbers move between runs. Internal topics are left out of the matches and refused by name: those the broker marks internal, MM2's own (D4), and names that start with `_`. A topic that holds no record is a bad answer.
- The count is "N topics visible to this user", because a broker leaves out the topics a user may not describe, without an error.
- **Question 17** uses what README:32 says the user knows. A start time means the 20 minutes from it, with no search; one that ends after now is a bad answer. D5's checks on it only warn, because the user chose it. It is also the way out when a search fails.

### D3. Connecting

- Through `kconn.Opts`, after question 8, with preflight's 20 s timeout. franz-go's own errors already say "is TLS missing?" and the like, so they are printed as they are, with the address.
- **With `PLAIN` there is an exception,** because `PLAIN` sends the password itself and a broker can quote it in its own message. Of an error that a broker sent, init keeps the text before the Kafka code and the code, and drops the broker's message. This holds for every later call too, because any of them can log in again.
- Then every broker is asked once (`kadmin.RTTFloor`, which preflight uses), and one that doesn't answer is named. That is a failed connection, because the search needs every leader. From a jump host the bootstrap can answer and a broker not. A cluster that gives no ID ends init, because nothing could be approved.
- **Each broker is also asked for its own cluster's ID,** and one with another ID than the bootstrap's is a failed connection that names both. A test cluster cloned from production can still advertise production's addresses, and the load would then go there under the clone's approval.
- A cluster ID or a broker's host that isn't printable is a failed connection, because question 9 shows them.
- init says that it is connecting, and to what. When nothing answers in the 20 s, it asks whether the port is open from here, in place of Go's "context deadline exceeded".
- Question 9 shows each broker's advertised address. When one is a loopback address and the typed bootstrap isn't, init says that the load would go to this machine.
- On a terminal, a failed connection starts again at question 1, with the earlier answers as defaults. The password variable is shown as `[as before]`.

### D4. Mirror topics (roadmap)

Labels are information for the user. Mirror mode replays any topic, so a label never stops a choice, with one exception: **a mirror is refused as a replay target,** because a Cluster Linking mirror can't be written to and writing to an MM2 mirror spoils it.

- **MirrorMaker 2, from names alone.** `A.x` is "likely a mirror of x from A" only when one of MM2's internal topics proves the alias A: `A.checkpoints.internal`, or `mm2-offsets.A.internal`, `mm2-status.A.internal`, `mm2-configs.A.internal`. `A.heartbeats` alone proves nothing, because a team's own topic can have that name, and `mm2-offset-syncs.A.internal` proves nothing, because it sits on the source side. A dotted name alone gets no label. With an alias proven and no topic matching it, init says that the mirrors may keep their original names. A custom separator isn't recognised.
- **Cluster Linking, through the brokers' REST Admin API,** when question 12 gives its URL (cp-server serves it on port 8090 by default): one `GET /kafka/v3/clusters/{id}/links/-/mirrors`. A topic is "a mirror of X over link L (status)". `STOPPED` means it was promoted and is an ordinary topic; every other status counts as a mirror. Without the URL, init says "not checked". With it, a chosen topic that isn't in the list is "not listed as a mirror", because the API shows only what the user may describe. If the answer says there is a next page, the list is incomplete and the rest stays "not checked": no public sample shows one, so paging isn't built.
- The call trusts question 6's CA file, follows no redirect, and sends a password only over `https`: a user with an `http` URL is a bad answer. The SASL password is never sent there.
- A REST call that fails is a warning, and labels stay "not checked". When a password was sent, the warning never repeats what the server answered.

### D5. The peak

- **What is counted:** offsets between two boundaries, summed over the chosen topics and all their partitions, on the UTC 5-minute grid.
- **The range:** from the start asked for or, if later, the time of the chosen topics' oldest records (the latest topic's), rounded up to the grid, to the last boundary at or before now. The oldest record's time comes from `ListOffsetsAfterMilli(0)`, so a lookback longer than the history costs nothing.
- **Only whole buckets.** A bucket that ends after now isn't sampled. An empty one counts 0. Nothing else is dropped: a batch that ended hours ago is the peak the user came for. When the topics' whole history is under one bucket, init says when it starts and when to come back, and stops. A day or a range before the history is a bad answer to question 17.
- **One call at a time per boundary, for all topics,** with a progress line at each tenth. A partition missing from a reply, an error, or an offset lower than the one before stops the search. There is one exception: a boundary with no record that late is answered with the end of the log, in a second request, and a record that arrives between the two makes that answer too high. When the next boundary then answers with a real record, its offset is taken for both. On a terminal question 17 is asked again; through a pipe init exits 1 with nothing written.
- **The window** is the run of consecutive buckets with the most records, as many buckets as fit `stepMinutes` × the lowest multiple: four at the defaults. With less history, fewer buckets, at least one. The newest wins a tie. **When the best is under 1.1 × the median, the rate is flat:** the newest window within a tenth of the best is taken, and init says that any busy one would do. With a single window nothing is flat.
- **A record stamped ahead of its neighbours makes a false peak.** The broker returns the first record in log order stamped at or after T. One record written at 02:00 and stamped 02:30 hides its partition until 02:30, and the next bucket then holds half an hour of traffic. The replay would send all of it at once. So before a window is taken, init reads up to 100 records at the start of each partition's range. When most of those behind the first are stamped more than a minute before the window's start, counted over the first nine or any longer run, the window is passed over, init names the partition and the stamps, and the next best is tried. One record behind the first isn't enough to judge by: it can be of the same batch, or a late one, and with 1% of records late that rule refused 155 of 400 real windows over 50 partitions. With fewer than nine behind the first, a late record or two are most of them, so such partitions are judged together: the window is false only when those that look so hold at least a tenth of its records. After 20 windows passed over, the busiest one found to be real is taken. When the 20 busiest are all false, init asks for the peak's start. The read keeps transaction markers and has a limit of 20 s. It needs READ, so the rights to the sources (D6) are asked right after question 15; a topic without READ isn't checked, the others are, and init says so, on screen and in the file. It says the same of a typed start whose first records can't be read. When a read fails in a search, the message names the window and says that giving its start takes it unchecked.
- **The window's end is checked too,** for a search and for a typed start. A record stamped ahead can hide its partition past the end, and the window then lacks what that partition received. So the same check runs on the records from the window's end on. Late records look the same there, as the stragglers of a batch that ends with its peak do. So init also reads the record just before them: when that one is newer than the first of the older ones by more than a minute, those are late, and init says nothing. Otherwise it names the partition and both stamps, on screen and in the file, and says that the older ones from before the window's end aren't in the window: a sentence that stays true if they were late after all. It never refuses the window. After a typed start, a failed call here only warns, and it isn't made when the first read failed.
- **Expiry,** worked out per partition, the lowest wins. A window is readable until its start plus `retention.ms` (`-1`: no limit). When `retention.bytes` is set and a partition's log start is above 0, a window that ends after that partition's oldest record is also readable only until its start plus that record's age. The partition holds nothing of an earlier window, so it sets no limit on one: otherwise a quiet partition with one young record would hide the peak. When the chosen window ends before the oldest record of such a partition, init says so, on screen and in the file, because the window lacks whatever that partition received. **A log smaller than its topic's `retention.bytes` isn't cut by size:** a broker cuts no further than that limit, so its records went to `retention.ms`, as a weekly batch's do. Without this, such a topic's peak would be passed over for a quiet window. It can still reach the limit before `retention.ms` ends the window. So where the time shown is `retention.ms`'s and a chosen topic has `retention.bytes` too, init says that the window can go sooner if a log reaches that first. init reads the logs' sizes (`DescribeLogDirs`, the largest replica) when a chosen topic has `retention.bytes`. That needs DESCRIBE on the cluster, and on a topic with tiered storage it gives only the local part. Where the size isn't known, a log that starts above 0 counts as cut, and init says that it can't tell. Both count only when `cleanup.policy` has `delete`. Windows readable for 24 hours come first, then those readable for 6 (a default run takes up to 5.7 hours), then the one that lasts longest, with a warning. A window with under a tenth of the records of the busiest real one is skipped in every tier: it is no peak, however long it lasts. **A busier window that was passed over is named,** on screen and in the file, with its average rate and its expiry, after the same check for a record stamped ahead. When the configs can't be read, the expiry is "unknown" and nothing is passed over.
- **What init says about the window,** on screen and as comments in the file: its times, its records per topic and average rate, the busiest 5 minutes' average, the median rate, the range searched, and until about when it is readable. When one topic's short history starts the range later than was asked for and another topic goes back further, it names that topic. It never says "peak rate": a burst shorter than 5 minutes shows only as a raised average.
- **Warnings, and init goes on:** a chosen topic with no record in the window; `cleanup.policy` with `compact` (the count is what was written, not what is left); an MM2 mirror stamped with `LogAppendTime` (the times are the mirror's, not production's); records stamped later than now, with how many records after them the search couldn't see; and a partition with records in the window and none at or after its end, because a run can't finish such a partition when its last offset is a transaction marker (`reader.go`, a known limit, to be fixed on its own).
- **No record in the range** is a bad answer to question 17. The message says that a search by time finds none, not that there is none, because a record stamped ahead can hide them all. It gives the newest record's time, on brokers that can say it (Kafka 3.0 or later). When that time is later than now, it says instead that a search by time can't see the records behind that one.
- At the end the window goes through `replay.WindowOffsets` and `Schedule.CheckSameTraffic`, the run's own rules, and the file gets `WindowOffsets`' count. That count can differ a little from the search's when a topic is live, so only a failed call, a count of 0 or a refused length is an error, and it is handled as a failed search.

### D6. Replay targets and rights

- A name is refused when it is a source topic, a mirror (D4), an internal topic, or named twice.
- **One that doesn't exist, or that the user may not see,** is accepted, because at a bank a topic takes a ticket. A broker answers "not authorized" for both when the user may not describe the name, so init says "doesn't exist, or your user may not see it". It becomes a thing left to do, with the `kafka-topics --create` line: the source's partition count and replication factor, and its `max.message.bytes` when that is above Kafka's default. init creates nothing.
- One with another partition count than its source gets preflight's warning.
- **One that already holds records** gets a line, on screen and in the file: a run adds its own to them, and whatever reads that topic gets them. It isn't a thing left to do, because it is normal after a first run.
- **Large records:** the replay's producer refuses a record over `target.producer.batchBytes` (131,072), whatever the topics allow. The file shows that setting as a comment, with its own limit: it holds for all replay topics, and one whose `max.message.bytes` is lower can refuse full batches of small records. When a source takes batches above Kafka's default, or an existing target takes smaller ones than its source, init says so.
- **Rights,** one request per topic, because one denied topic fails a whole request. Missing READ on a source topic, or READ or WRITE on a replay target, is left to do. A run also needs READ on consumer groups that start with `understudy-`: init describes one made-up group, and "not authorized" is left to do. Any other answer doesn't prove READ, so on a cluster with SASL or client certificates the ending lists the ACLs a run needs.

### D7. Metrics endpoints

- Each is fetched once with the kind of HTTP client the run uses, so a proxy setting counts the same. For each, init says which broker answered. A broker with no endpoint is named.
- **When `window.Judged` says that a metric every step is judged by is missing, it is the first thing left to do,** on screen and beside the endpoints in the file: no step can pass until that broker's exporter uses Understudy's rules file. Other missing metrics are one line. The replay topics' own metrics aren't asked about, because the topics may not exist yet.
- An endpoint that doesn't answer stays in the file and is left to do, because the jump host may not be the host that will run the test.
- **An endpoint that reports a broker this cluster doesn't have** is left to do: a run would judge by another cluster's broker. Another cluster with the same broker IDs can't be told apart.
- `:PORT` becomes one endpoint per broker, on its advertised host, without repeats.

### D8. The file

- A Go template of the whole file with comments, not a YAML encoder's output. Every value that came from an answer or from the cluster is a JSON string, which is valid YAML. Everything of that kind inside a comment goes through `%q`, so that a newline in a name can't end the comment. The exception is a partition such as `orders[0]`: Kafka allows only letters, digits, `.`, `_` and `-` in a topic's name.
- Active: only what differs from a default or is required. Shown as comments: multiples, `stepMinutes`, warmup, thresholds, catch-up, no-loss, broker-loss (off, and why), `source.cluster`, `source.conditions`.
- TLS paths are written absolute, so they mean the same to init and to `Load`.
- **Without a Prometheus endpoint** the file has the metrics block commented out, with what to put there, and the ending says that `validate` refuses the file until then.
- It is created with `O_EXCL` and mode 0600: it names users and hosts, and the owner can widen it. Then `config.Load` and `Unsupported()` read it back. If `Load` refuses it, that is a bug in init: the file stays, so that no answer is lost, and the message says both.
- **The end:** what is left to do, how long a default run takes, then `understudy validate` and `understudy preflight`, with `-c` when it isn't the default.

### D9. Code

- `internal/wizard`: the questions, the search, the names, the template. The cluster is a small struct of functions (topics, offsets at a time, configs, rights, the first records of a range, `WindowOffsets`), so that unit tests need no broker. `kfake` stays out of `go.mod`.
- `cmd/understudy/main.go`: a thin `initCmd`, and a `stdin` package variable beside `execute`, so that `run(args, stdout, stderr)` keeps its signature. `internal/config` exports its check of a name and its reading of an endpoint.
- No new dependency.

### D10. Docs

- README: the quick start's step 2, the Commands table and line 11. STATUS: init moves from "Not built yet" to "Works today". `docs/comparison.md` has nothing on init.
- **For the maintainer, a wording question:** README:110 says the wizard will "find your clusters". It can't. The slice changes the line to "Answer its questions; it finds your topics and their peak" only after his yes; until then the line stays, and the PR says so.
- `examples/understudy.yaml` says that init wrote it. init's file looks different, and three tests expect that example to be refused. The slice leaves the file alone and asks.

## Tests

- **Unit, with made-up answers and a made-up cluster:**
  - Questions: every default, a bad answer on a terminal and through a pipe, input that ends there, and `-`. The order is the same whatever the cluster says. A password typed at a variable question appears in no output. Question 9 through a pipe refuses `yes` and another cluster's ID.
  - Mirrors: the names, with `payments.orders` and a lone `iot.heartbeats` as decoys; the REST list with an `ACTIVE`, a `PAUSED`, a `STOPPED`, a next page, a 401, a redirect, and a user with an `http` URL.
  - The search, on hand-worked grids: a tie, an empty bucket at the end, short history, two topics of different age, a flat rate, a record stamped 30 minutes ahead, each expiry tier, `retention.ms` of -1, a bigger window passed over, offsets that go down, a missing partition.
  - The template, with names that hold `"`, `#`, `: ` and a newline.
- **Every file written in a test goes through `config.Load` and `Unsupported()`.**
- **Live, on the all-in-one lab** (`TestLiveInit…`):
  - Its own topics, with records stamped in the past as base traffic, a 20-minute peak and base traffic again; a second topic whose log ends with its peak; a third with one record stamped 30 minutes ahead. Scripted answers over PLAINTEXT and over SASL_SSL. The window is the planted one, to the second, and its count is the planted one. Then `run.Execute` with `PreflightOnly` passes on the file.
  - A user with restricted ACLs (`TestACLInit`): a hidden topic, a missing WRITE, the group. Neither lab enforces ACLs, so it runs on a throwaway broker, as slice 4.3 did, and is skipped without one.
  - MM2 names: topics made by hand, `A.checkpoints.internal`, `A.orders` and the decoys.
- **The binary through a pipe** on the lab: init, validate, preflight.
- **Cluster Linking:** the REST part is proven against the documentation's sample answers. One manual pass on a throwaway pair of linked brokers goes in the PR as evidence, not as a gate.
- Every new test has mutation rows in `testdata/mutations/init.tsv`.

## Known limits, stated in the docs

- Counts are records, not bytes. The busiest window by records may not be the busiest by bytes.
- A transactional or compacted topic's count includes offsets that hold no record.
- On tiered storage a long search reads old segments' indexes from the object store.
- MM2 mirrors are recognised only under the default naming.
- A record stamped ahead hides its partition's traffic between the next record's stamp and its own. init names both stamps; if the real peak lies between them, the user has to give its start. What it hides past the window's end is named, unless the first older record behind it is itself more than a minute late: then it looks like late records, and init says nothing. No start brings those records back. When its stamp lies inside the window, the busiest 5 minutes' average is too high. A batch of more than about 50 records stamped ahead gets past the check, and the window then holds more traffic than its 20 minutes had.
- A REST Admin API that wants a client certificate can't be read, and the labels stay "not checked".
