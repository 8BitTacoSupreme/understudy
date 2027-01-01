# Record sizes that differ: the verdict counts bytes too

Status: settled, 2026-12-29, after research, a prototype, an adversarial check and a model of 20.2 million steps, run again on the rules as they were built. It is built in four slices, A to D, once the HTML report is merged. Code is cited at 55aeb9c. A decision marked **call** isn't forced by the research; its cost is named. In quoted output the status mark is left out.

## Why

Understudy replays every record at its own size and at its own time. But what it says about the result counts records only. Four things go wrong when sizes differ:

| # | What happens | What Understudy says today |
|---|---|---|
| H1 | One record of 140,000 bytes among 19,001. Understudy's own producer refuses it, because it doesn't fit `target.producer.batchBytes` (131,072). | "Doesn't sustain 1x the recorded window's rate: 1 produce errors (last: MESSAGE_TOO_LARGE: … larger than the max message size the server will accept …)". No server was asked. |
| H2 | 0.75% of the records hold 82% of the bytes. The cluster acknowledges none of them, or takes them up to 20 s late. | "Sustains at least 1x … every step passed." |
| H3 | Large records fill the producer's 32 MiB buffer. The next large one waits for room until something is acknowledged, also past the step's end. What is due behind it is in no count, and small records still get through. | "Sustains at least 1x … every step passed", with half of the large records never sent. |
| H4 | A nightly job sends fewer, larger records. `init` ranks windows by the number of records. | "It is the busiest 20 min", about a window with 4% of the bytes of the heaviest one. |

H1 to H3 were each seen on a lab with today's code. The records there were held back by a test, not by a cluster that failed.

Success: a step passes only if 99% of its bytes arrived in time too, a record that Understudy can't send is never blamed on the cluster, and a run whose records all have one size reads as it did.

## Goals

- Judge a step's bytes by the same 99% as its records.
- Count apart what Understudy can't send, and name the value to set.
- Show how large the records were, and how many bytes came late.
- `init` says that its peak is the peak by number of records, points to the bytes-in graph, and warns when record sizes look different at other times.

## Non-goals

- Splitting, padding, generating or changing records.
- A new setting. The rules are fixed, like keep-up's others, so every run is judged the same way.
- A search by bytes in `init`. It would read up to gigabytes from the source cluster, and an early stop that keeps this cheap missed a planted nightly job in 1 of 5 tries.
- Bytes in catch-up's backlog, in broker-loss's p99 for each second, or in observe mode's numbers. See Known limits.

## Anti-goals (failure even if it technically works)

- **A verdict that changes for a run with one record size.** Three exceptions:
  - When every record is too large to send, the false "fail" becomes "inconclusive".
  - When all records are of a size 1 to 3 bytes over what fits (or, with a `batchBytes` over 33,554,432, up to 78 bytes over that), they were judged and are inconclusive now: see Known limits.
  - With a `batchBytes` over 131,072 a replay's observer reads more at a time (D10), so the latency it measures changes, and the verdict can change with it. In a simulation of 10 ms and 1 Gbit/s, with records of 1 kB and 5,000 of them at once every 5 s, the p99 went from 123 to 86 ms.
- **One large record fails a step.**
- **Understudy's own limit reads as the cluster's failure.**
- **A step passes with more than 1% of its bytes late, and the report doesn't show it.**
- **A slice that makes the report say something false until the next one is merged.**

## Approaches

1. **Count the same records twice, by number and by bytes, and judge the same 99% on both (picked).** Today's rules stay as they are and come first. The new ones speak only where those can't see. Cost: a new verdict rule, a new `run.json` schema, and about 60 ns for each record.
2. **Only show the sizes.** Rejected: the line that goes to the change board would still say "Sustains 5x" with 82% of the bytes missing.
3. **A p99 weighted by bytes.** Rejected: it is a different number than today's even when all sizes are equal, and one or two large records decide it.
4. **Judge the bytes within `thresholds.p99Ms`,** 100 ms by default. Rejected: that limit is for 99% of the records. In the model it failed up to 18.6% of healthy steps with short stalls. Within 1 s it was none of 3,000.

## Design

### D1. A record that is too large to send (slice A)

**Rule.** Before a record is sent, `Producer.Send` (`producer.go:138`) compares the size of a batch that holds it alone with the smaller of `target.producer.batchBytes` and 33,554,432 bytes, the producer's whole buffer. If the batch is larger, the record isn't handed to the producer. It leaves `scheduled`, isn't in `sent` or in any count of bytes, and goes into a count of its own.

- The size is the most that franz-go counts, before compression: 65 bytes for the batch (its 61-byte header, and 4 for its length), then the record with its key, value, headers and length fields. For a record without key or headers and a value of 140,000 bytes that is 140,076. It is never under what franz-go counts, so what franz-go refuses is never sent. It is exact until franz-go knows the broker's produce version, and 3 bytes over from version 9 on (Known limits).
- The count goes up each time such a record is due, as every count of a step does: a looped window can count one record more than once, and shadow counts each copy.
- An event of `source.conditions` doesn't count it either: the `records` of a pause are those that it held and that were sent at its end.
- `validate` gets no new limit. A `batchBytes` over 33,554,432 is accepted today and works for smaller records.

**Verdict.** One such record in a step's window makes the step **inconclusive**. When something else failed the step, it stays a fail, and this reason follows the others. When everything that was due was too large, it is the only reason: "no E2E was measured" and "nothing was scheduled in the window" are left out, because it explains both. In shadow, `scheduled` also has the growth of the tail's lag, and that part is taken out before this is asked. When that part is over 1% of all that was due, too large or not, the tail fell behind: the step also keeps `fell behind schedule: …` and what follows it on the tail's pauses or throttling, because nobody knows the sizes of what wasn't fetched. Today's rule for a step that fell behind holds for it unchanged: a fail when a broker throttled Understudy for at least 5% of the window, when the p99 time to ack is over `p99Ms`, or when something else failed the step, else inconclusive. Throttle time and acknowledgements count by the second they arrive, so they are signs against the cluster even when nothing due in the window fit. **Call:** one is enough, because one line in the config fixes it, and "your real traffic" has to mean all of it. Cost: nothing above that rate is tried, and catch-up and broker-loss don't run unless a lower step at 1x or above passed.

**What a broker refuses stays a produce error and a fail.** That is the cluster's answer.

**The whole run's count** is in `replay.too_large`, because the warmups, catch-up and broker-loss send too. When it isn't 0:

- the run gets a note, and the page a line under "Before you rely on this run" (texts in D7);
- no-loss keeps its status, and its bracket says what it didn't check: `(18000 checked; 1 record was too large to send and isn't counted)`. The clause comes last, after those about 1x traffic and failed sends.

**Advice that works for compressed records.** `batchBytes` counts before compression, a topic's `max.message.bytes` after it. A 3 MB XML document needs a `batchBytes` of 3,000,078, and a topic with the default limit of 1,048,588 took it. So the reason names the value for `batchBytes` and mentions `max.message.bytes` only for when the cluster refuses. Preflight doesn't warn about the two. The comment that `init` writes today, "but not above any replay topic's max.message.bytes" (`file.go:116`), goes.

### D2. The counts (slice B)

For the records **sent** in a step's window, by the second of their send, records and bytes (key and value, as `send_bytes` today) of:

| Count | The record was | Used for |
|---|---|---|
| `sent` | sent | the whole |
| `late` | sent more than 1 s after it was due | rule 2 |
| `acked` | acknowledged, whenever that was | who is at fault |
| `read` | read back, whenever that was | who is at fault |
| `in_time` | read back within **the byte limit** of its send | rule 1 |
| `within_p99` | read back within `thresholds.p99Ms` of its send | shown, never judged |

- **The byte limit** is 1 s, or `thresholds.p99Ms` where that is longer.
- **`left_out`,** beside `late`, `in_time` and `within_p99`: the size of the largest record that the count makes missing. For `late` that is the largest late one, for the others the largest that was sent and isn't in the count. Two more histograms of sizes for each second, of the records in time and of those within `p99Ms`, show which size that is: the largest of which fewer came than were sent. It is at most 0.1% too high, and never too low.
- All six follow the same records. So a burst that the window's edge cuts can't be in one count and miss in the next.
- A second whose records could still arrive in time when the step is judged is left out of all six. A step is judged 4.2 s after its window ends, so this happens only with a `p99Ms` above 4,200. With keep-up, the run's note on bytes then says how much of a window that is: about the last 26 s with 30,000.

### D3. The three rules (slice B)

They come after today's rules, which don't change but for one ending (below the table). **Missing** is `sent` minus the count that the rule looks at. A share of bytes is always taken without one record, the largest of the missing ones:

```
share of the bytes   = (missing bytes − largest missing record) ÷ sent bytes
share of the records = missing records ÷ sent records
```

**Rules 1 and 2 speak when the share of the bytes is over 1% and larger than the share of the records.**

- A single missing record never makes them speak, whatever its size.
- It has to be a missing one. A larger record that arrived must not excuse others: with the largest record **sent** left out, one of 25 MB that came in time hid 400 of 50 kB that were never acknowledged, 36.4% of the bytes, and the step passed.
- With one size they can't speak: of n records, k missing give (k−1)/n for the bytes, and that is never more than k/n.
- Two problems at once add up. One topic never acknowledged and another 30 s late, each under 1% of the records, passed an earlier form of the rule with 88.9% of the bytes missing.

| | Looks at | Verdict |
|---|---|---|
| **1. Arrived in time** | `in_time` | **Fail.** But **inconclusive** if the rule is silent once the records that were acknowledged and never read count as in time: then Understudy's reading may be the limit. Both times the same record is left out |
| **2. Sent on schedule** | `late` | As today's rule for records that fell behind (`keepup.go:188-203`): **fail** when a broker throttled Understudy for at least 5% of the window, when the p99 time to ack is over `p99Ms`, or when something else failed the step. Else **inconclusive** |
| **3. Behind at the end** | each partition's sender | **Fail** when it is over the limit, nothing before the byte rules has failed the step, and the records differ in size. Records that were only late haven't failed it |

Rule 1 needs a measured end-to-end latency. Without one the step is inconclusive already, as today. The order is 1, 3, 2, so that a cluster that rule 3 found too slow isn't excused by rule 2.

**Today's reason for a step that fell behind** ends in `: the cluster showed no sign of saturation, so Understudy itself may be the limit (…)` when nothing speaks against the cluster. When rule 1 or rule 3 then fails the step, it stands without that ending, as it does today beside any failure found before it, and after the byte rule's reason. When rule 1 is inconclusive, it keeps it. Rule 1's own inconclusive reason loses its `, so Understudy itself may be the limit` in the same way, when rule 2, rule 3 or something before the byte rules failed the step.

**Rule 3.** When the producer's buffer is full, `Produce` waits for the cluster's next acknowledgement. What falls due behind the waiting record is in no count, rules 1 and 2 included. So for each source partition Understudy keeps when its sender took its last record, and how long `Produce` held it. At the window's end that says how far behind its schedule this waiting has put the sender.

- **Limit: 1 s + 1% of the window.** 13 s for 20 minutes, 2.2 s for 2 minutes, 1.6 s for broker-loss's baseline minute. In the middle of a window, a step stops passing when over 1% of its records are sent more than 1 s late. A sender that is L behind at the end holds back what was due in the last L, and all of it but the last second's is over 1 s late already. So the end is as strict as the middle.
- **Only waiting for room counts.** The time that `Produce` held a record is counted only if the buffer was full meanwhile. Without that, the microseconds of ordinary calls add up for a sender that is late for another reason: a source 30 s late, at 10,000 records a second on each of 12 partitions, would come to 4.5 s in 2 minutes, and the cluster would get the blame.
- **A wait that the sender has made up for doesn't count.** A sender that is behind takes its next record at once. So the time in which it had nothing to take is taken off what it was behind, and after 1 s of that it isn't behind. With a source on time the record's own delay says the same. With a late source it doesn't: 0.1 s of waiting every 5 s would add up to "20 s behind" after 20 minutes with a source 20 s late. Some of it can still stay when the source is late and the sender waits for much of the time: in 4,000 random windows of 2 minutes with long waits, about 100 came out over the limit without being so (60 to 282 when the model tried it again, by the sizes and by how the source was late). With a source on time, a record every 2 to 40 s and a wait that ended less than 1 s before the window's end, it can happen too: in 30 of 4,000 random windows with many long waits (in 40 before that time was taken off).
- **At a high rate "behind at the end" can be too low.** The time with nothing to take also holds the sender's own work for each record. So above about half of the speed that Understudy itself can reach, the figure can be too low for a cluster that stalled just before the window's end. With 2 CPUs, 12 partitions and 1,000,000 records a second it was 2.0 s in place of 4.1 s, 4 s after a stall of 5 s. It is never too high for this reason.
- **So a cluster that stalls just before the window's end can go unseen by this rule** when Understudy itself can only catch up at less than about twice the load: a busy sender, and also a sender that waits for the reader because its read-ahead has run dry. In the model, of the steps over the limit that today's rules pass, 49 of 280 passed with a catch-up at 1.1 times the load, 12 of 192 at 1.5 times, and none at 2 times (47 of 278, 12 of 192 and none for the reader). Today's rules pass all of them.
- **The topic that it names is where Understudy was furthest behind,** and it needn't be the one whose records weren't acknowledged. All senders share the buffer: when one topic's records fill it, the others wait too, also for a broker that acknowledges at once. So the reason blames no topic.
- **How it knows:** `Producer` counts what its buffer holds as franz-go does, records and bytes with headers, from just before `Produce` until the record's promise. A record that has to wait, or one that came after it, takes that count over 50,000 records or 33,554,432 bytes.
- **A late source, or a busy host, doesn't trip it while the buffer has room.** Two cases fill the buffer without the cluster's fault. They are under "What it costs a healthy cluster".
- **It isn't judged when all records have one size.** "All" is every record that the run's senders have taken so far, not the window's: a large record that has been stuck since the warmup isn't in the window, and it is the very case that the rule is for. **Call:** without this exception the rule would change verdicts for one size too, all for a cluster that stops in a window's last seconds. In the model that was 52 of 1.9 million steps. Cost: a run with one size can still pass such a stop, as today, but the table in D4 now shows it.

**Rule 2's words.** Today's text for a late sender ends in "so Understudy itself may be the limit". For large records a full buffer, a slow link or one large burst does the same, so the text names them (D7).

### D4. What the reader sees

**A table, "Record sizes" (slice B),** under keep-up in `report.md` and `report.html`, a row for each step. An example:

| Step | Multiple | Size, typical / largest | MB/s, mean / busiest second | Later than 100 ms or never, records / bytes | Later than 1 s or never, records / bytes | Behind at the end |
|---|---|---|---|---|---|---|
| 0 | 1x | 100 B / 100 kB | 0.60 / 1.3 | 0.07% / 12.49% | 0.00% / 0.00% | under 1 s |
| 1 | 2x | 100 B / 100 kB | 1.2 / 2.5 | 0.17% / 29.16% | 0.12% / 20.83% | 15.2 s on payments-docs |

- **The bytes are shown as they are judged,** without the largest of the records counted there, and never below 0. So a step that passed with one late record of 10 MB reads `0.01% / 0.00%`, and not "90.9%" under a pass.
- "Typical" is the median, within 0.1% and never above the largest. Sizes read as `100 B`, `1.0 kB`, `100 kB`, `1.2 MB` (1 kB is 1,000 bytes). MB/s has two digits below 10.
- The first "Later than" column has `p99Ms`. When that is 1,000 or more, both limits are the same, and only one column is left.
- A step in which nothing was sent reads `n/a`. A step without `volume` in `run.json` has no row, and without rows there is no table.
- With one size the row reads `1.0 kB / 1.0 kB`: this run says nothing about large records. When the large ones are stuck all through a window, the row looks the same: the sizes are of what was sent in it.
- What was sent late has no column. The text under the table says that a step's reasons name it.

**The run's note** on how a step passes gets a sentence in slice A and a second note in slice B (D7). On the page, a line under "How far from the limits" says what is left out of that row's bytes, and points to the notes for how bytes are judged and to the table for more on sizes.

**On the page only (slice C):**

- A panel in the chart of the run over time, after "Records per second": `Bytes sent per second` (`replay` `send_bytes`), or in observe mode `Bytes read per second, compressed` (`observer` `wire_bytes`). One blue line, treated as the record rates are: the same seconds left out, the same zeros. Without a point it says `Nothing was measured here.` What was sent counts when the producer takes it, so while a broker is away the line goes on: outside observe mode the text under the chart says so (D7).
- A row in the table of limits: `Bytes later than 1 s or never` · `0.42%` · `at most 1%`, with its bar. It is the table's number. A step can pass with more than 1% there when an even larger share of its records is late; then the limit reads `at most 1%, or the records' share (1.23%)`, without a bar.
- The headings of Record sizes may take more than one line, and break between words only. No other table's do. On one line each they push the last two columns out of sight on a computer.
- On paper, a range in the numbers behind the chart breaks between its words: with the column of bytes that table can be wider than the sheet, and a number that is cut off passes for another.

No CSV gets a column. `timeseries.csv` has `send_bytes` already.

### D5. `run.json`, schema 14

| Field | Slice | Holds | Left out |
|---|---|---|---|
| `replay.too_large` | A | the whole run's: `records`, and `needs_batch_bytes`, the `batchBytes` that the largest needs | when there was none |
| `keep_up.steps[].send.too_large` | A | the same, for records due in the step's window | when there was none |
| `keep_up.steps[].volume` | B | D2's six counts, each `records` and `bytes`; in `late`, `in_time` and `within_p99` also `left_out`, unless it is 0; `busiest_second_bytes`; `sizes` with `p50` and `largest`, in bytes | never, in a finished step |
| `keep_up.steps[].send.behind_ms`, `behind_topic` | B | rule 3's time, and the source topic it was on: the furthest one | up to 1 s |
| `keep_up.steps[].send.one_size` | B | `true` beside `behind_ms` when all records had one size, so rule 3 didn't judge it | otherwise |

Step 1 of the example above:

```json
"send": {"behind_ms": 15200, "behind_topic": "payments-docs"},
"volume": {
  "sent":       {"records": 2412000, "bytes": 1440000000},
  "late":       {"records": 0, "bytes": 0},
  "acked":      {"records": 2412000, "bytes": 1440000000},
  "read":       {"records": 2412000, "bytes": 1440000000},
  "in_time":    {"records": 2409000, "bytes": 1140000000, "left_out": 100000},
  "within_p99": {"records": 2407800, "bytes": 1020000000, "left_out": 100000},
  "busiest_second_bytes": 2500000,
  "sizes": {"p50": 100, "largest": 100000}
}
```

No release has written schema 12 or 13, so **one number, 14, covers all slices**. Slice A raises it. A part that a build didn't write yet is absent and reads as "not measured".

### D6. `init` (slice D)

**The words.** After a search, the window's lines, on the screen and as comments in the file, say what was counted, and where to look. A start that the user typed gets neither, as it wasn't searched. When the window is all that was searched, as with topics of the last 20 minutes, there is no other window to look for, and the pointer to the graph is left out.

**The warning.** The window that `init` picked and the topics' whole logs are compared by their mean record size, both as stored on the brokers:

- **The logs' mean** is the logs' bytes divided by their records: one DescribeLogDirs request to each broker, and the start and end offsets.
- **The window's mean** comes from the first records of each partition in the window. `init` reads those today already, to find records stamped ahead (at most 256 KiB a request; it stops at 100 records). Each partition's mean counts by its number of records in the window. **No record is read that isn't read today.**
- **It fires when the logs' mean is at least 1.4 times the window's.** **Call:** 1.4 separates the planted topics below. It wasn't tuned on real ones. Cost of a wrong warning: a look at a graph.
- **No warning, and no word about it,** without READ on a topic, without DESCRIBE on the cluster (then a broker doesn't give its logs' sizes), when no broker that answers within 30 s has a replica of one of the logs, on tiered storage (the brokers know only the local part), or when a topic's configs can't be read. None of these takes the pointer to the graph away.
- **Where it can be wrong:** a log cut by DeleteRecords (Kafka Streams' repartition topics) can bring a wrong warning, because its start offset can lie inside a segment whose whole size counts. A compacted log has fewer records than offsets: its mean comes out too low, and that of all chosen topics with it, so the warning can be missing. In principle it can be wrong too, as the batches read for the window can go on past its end.

Worked out from eight planted topic sets whose every batch is known, a day each. `init` itself has since run on the lab against a planted day with a nightly job of 1,800 records of 20,000 bytes among 180,000 of 200: the logs held 408 bytes a record and the window 212, and it warned; without the job it didn't. The table:

| Planted | Bytes in the window that `init` picks, of the heaviest | Logs' mean ÷ window's | Warns |
|---|---|---|---|
| one size | 100% | 1.00 | no, rightly |
| a nightly job of large records | 4% | 1.71 | yes |
| records that compress worse at night | 8% | 1.65 | yes |
| small records and a topic of documents | 27% | 1.47 | yes |
| bursts of 5 s, once an hour | 64% | 1.62 | yes |
| the same bursts, exactly on the hour | 63% | 0.07 | **no, missed** |
| 36 large records in one night | 15% | 1.18 | **no, missed** |
| sizes with a heavy tail | 94% | 1.32 | no, rightly; it would on 6 of its 30 busiest windows |

It also misses a job that ran on one night of a week: the week's mean dilutes it to about 1.1. And it can fire with one record size, when batches fill up only at the peak, because small batches cost more bytes a record. The text allows for that.

### D7. Texts

Numbers are examples. Counts in reasons have separators; values to set have none, so that they can be pasted.

| Slice | Where | Text |
|---|---|---|
| A | Reason, too large | `34 records were too large for target.producer.batchBytes and never sent, so this isn't your whole traffic: set it to 866904 or more. If the cluster then refuses records, raise max.message.bytes on the replay topic` · for one: `1 record was too large …` |
| A | The same, over 33,554,432 | `3 records were too large to send, so this isn't your whole traffic: the largest needs a batch of 40000078 bytes, and Understudy sends at most 33554432` · for one: `1 record was too large to send, so this isn't your whole traffic: it needs a batch of …` |
| A | Note, whole run | `34 records were too large for target.producer.batchBytes (the largest needs 866904) and were never sent: no test counts them.` · for one: `1 record was too large for target.producer.batchBytes (it needs 866904) and was never sent: no test counts it.` |
| A | The same, over 33,554,432 | `3 records were too large to send (the largest needs a batch of 40000078 bytes, and Understudy sends at most 33554432): no test counts them.` · for one: `1 record was too large to send (it needs a batch of 40000078 bytes, and Understudy sends at most 33554432): no test counts it.` |
| A | Page, "Before you rely on this run" | `34 records were too large to send, so no test counts them.` · `1 record was too large to send, so no test counts it.` |
| A | "Replayed …" in both reports, only when `replay.too_large` is there | `Replayed a window of 2000 records from users (cluster g) into users.replay, without those too large to send, in steps of …` |
| A | Note "Shadow mode: …", in its second sentence | `A step's scheduled count is the copies it fetched, without those too large to send, plus the multiple times the growth of the tail's lag behind the source, so a tail that fell behind can't pass.` |
| A | No-loss, in the bracket | `; 34 records were too large to send and aren't counted` · `; 1 record was too large to send and isn't counted` |
| A | Note "A step passes when …", added at its end | `A record too large for target.producer.batchBytes is never sent, and makes a step inconclusive.` |
| A | `init`'s file, `batchBytes` | `# a larger record is never sent, and makes a step inconclusive: raise it if a topic holds larger ones` |
| A | `examples/understudy.yaml`, `batchBytes` | `# also the largest record Understudy sends, before compression` |
| A | Schema, `batchBytes` | `The largest batch the producer sends, in bytes before compression. A record that doesn't fit is never sent and makes a keep-up step inconclusive.` |
| B | Reason, rule 1, fail | `900 of 100,000 records, with 82.0% of the bytes, didn't arrive within 1 s of their send (at most 1% of the bytes may)` · when some weren't acknowledged, also: `; the cluster hadn't confirmed 900 of them` |
| B | Reason, rule 1, inconclusive | `900 of 100,000 records, with 82.0% of the bytes, didn't arrive within 1 s of their send (at most 1% of the bytes may); the cluster acknowledged 890 of them that Understudy never read, so Understudy itself may be the limit` · without `, so Understudy itself …` when rule 2 or 3, or something before the byte rules, failed the step |
| B | Reason, rule 2 | `fell behind schedule with the large records: 900 of 100,000 records, with 82.0% of the bytes, were sent more than 1 s late` · with throttling, the text about it that follows today |
| B | The same, inconclusive, also | `: the cluster showed no sign of saturation, so a burst too large for the network or for Understudy's buffer, or Understudy itself, may be the limit (its host's 1-minute load averaged 2.1 on 8 CPUs; Understudy used 0.4 cores)` |
| B | Reason, rule 3 | `the cluster acknowledged records too slowly: at the window's end Understudy was 291.5 s behind on payments-docs (at most 13 s) because its buffer was full, and what it couldn't send is in no count` |
| B | Today's reason for a step that fell behind, when rule 1 or 3 failed it | `fell behind schedule: sent 9800 of 10000 scheduled records, p99 send delay 1500 ms` · without `: the cluster showed no sign of saturation, …` |
| B | Note, a new one after "A step passes when …" | `Bytes are judged too, because a few large records can hold most of them. A step doesn't pass when over 1% of its bytes were sent more than 1 s late, or didn't arrive within 1 s of their send, and that is a larger share than of its records; the limits on records judge the rest. The largest of those records is left out of the bytes, so a single record never fails these two checks. A step also fails when, at the window's end, a partition is behind by more than 1 s plus 1% of the window because the cluster hadn't acknowledged what was sent before; that isn't judged when all records have one size. A burst of large records can need more than 1 s to arrive on a healthy cluster that is far away or behind a slow link: a thresholds.p99Ms above 1000 raises the limit on arriving, for every record. The one on sending stays at 1 s.` With a `p99Ms` above 1,000, "within 1 s", "more than 1 s to arrive" and "above 1000" have its value. With one above 4,200, after "never fails these two checks." also: `With a thresholds.p99Ms of 30000 they leave out what was sent in about the last 26 s of a window: it can still arrive in time when the step is judged, 4.2 s after the window.` |
| B | Under the table | `Sizes are of key and value, of the records sent in the window. Later or never: those of them that weren't read back within that time of their send; the largest of these is left out of the bytes. Records that Understudy sent late have no column: where they kept a step from passing, its reasons name them. Behind at the end: how far behind its schedule a partition was when the window ended, because the cluster hadn't acknowledged what was sent before, there or on another topic. What was due there since is in no count.` When a step has `one_size`, also: `With one record size it is shown and not judged.` |
| C | Page, under the limits | `The largest record that came later or never is left out of these bytes. How bytes are judged is in the notes; more on sizes is under Record sizes.` |
| C | Page, under the chart of the run over time, after the text on the rates, not in observe mode | `Sent: taken by Understudy's producer, acknowledged or not.` |
| B | Preflight of a rerun, warning | `the original was judged by counts of records only; this build judges their bytes too, so with record sizes that differ this rerun can fail where the original passed` |
| D | `init`, the window | `It is the busiest 20 min by number of records from 2026-12-22T00:00:00Z to 2026-12-29T00:00:00Z.` What follows the range today stays |
| D | `init`, a flat rate | `The number of records a second from … to … is flat, so any busy 20 min would do.` What follows stays |
| D | `init`, the warning | `The topics' logs hold 197 bytes a record on average, and the first records of this window 115, as stored: at other times records are larger, or batches smaller.` |
| D | `init`, after every search with more than one window in its range, last of these | `If your records differ in size, the busiest 20 min by bytes can be another window: look at your brokers' bytes-in graph, and change from and to in the file to test that one.` |

Rule 2's reason has to start with `fell behind schedule`: shadow mode adds the tail's pauses to a reason that starts so (`shadow.go:293`).

### D8. What each kind of run does

| Run | What it does |
|---|---|
| **One record size** | Same verdict, same reasons, same numbers. New: the table, the notes, the row in the limits, the chart's panel. The three exceptions are under Anti-goals; the last two of the Known limits say more about the second |
| **Mirror, shadow** | The same rules. In shadow the counts are of copies |
| **`source.conditions`** | The same rules. A flush or a burst of over 32 MiB goes out late, and can now make a step inconclusive or fail it. Its reasons name the pause, as today |
| **Observe** | No producer, so nothing is counted, judged or tabled. Slice C adds the bytes panel |
| **Catch-up** | Its verdict doesn't change. It builds its backlog at the highest rate that passed, and that can be lower now |
| **Broker-loss after keep-up** | Its verdict doesn't change, and it still needs a step at 1x or above that passed. A record too large during the event is no longer a failed send, which reads as "fail" today: the note counts it |
| **Broker-loss without keep-up** | The baseline minute is judged by all the rules. Anything but a pass ends in `not run` with the reason, as today. `run.json` has no step, so there is no table |
| **No-loss** | Its verdict doesn't change. The bracket names what was too large |
| **An older folder,** schema 12 or 13, with `report` | Keeps its stored verdict. `report.md` and the CSVs stay the same byte for byte, without a table, but for the `report.md` of a run with an empty keep-up verdict or one that sent nothing (the anti-goals of the HTML report's design). `report.html` stays the same too until slice C; then it gains the panel and says `updated` |
| **`rerun`** | Takes schema 13 and 14. No setting is new, so no test hash changes. It is judged by this build's rules. The warning in D7 comes when the original is schema 13, or has keep-up steps without `volume`. A rerun repeats the original's `batchBytes`: whoever has to raise it needs a new run |
| **An older build** | Refuses a schema 14 folder and names the version, as today |

**Failure paths.** The rules read counters that are in memory. There is no new request, file or timeout in a run, and a step that ends in a replay error is inconclusive as today, whatever the counts say. In `init` the only new request is DescribeLogDirs, and its failure is silence (D6).

### D10. What a replay's observer reads at a time (a pull request of its own)

At most `min(max(1 MiB, 8 x batchBytes), 50 MiB)` from a partition in one fetch; before, 1 MiB, franz-go's default. The producer has up to 5 batches of a partition open, and a fetch also takes the time of its transfer: in simulations at 1 Gbit/s 5 x fell behind in cases where 8 x didn't. 8 default batches are 1 MiB, so with the default `batchBytes` or a smaller one nothing changes. 50 MiB is franz-go's limit for a whole fetch. `run.json` has the value under `observer`, as `fetch.max.partition.bytes`, and `tunings.csv` a row. Observe mode keeps 1 MiB: an outside producer's batches aren't known. **Call.** Cost: with a raised `batchBytes`, small records wait longer behind a burst, and franz-go holds more in memory, up to a fetch of 50 MiB for each broker and what it decompresses to (both under Known limits).

## What it costs a healthy cluster

From a model that shares a link between partitions and calls the real verdict code: 3,844 combinations of size mix, burst, rate and stall, 20.2 million steps, all with a round trip of 10 ms. No broker was involved. On 700 steps, record by record, it agreed with the real counters. The averages are over the combinations, not over real clusters. "Loses its pass" means that today's rules pass the step and the new ones don't. **The model was run again on the code as it was built,** and the table has those numbers: 792 combinations, 38.3 million steps, with every record of a step simulated. (An earlier run on the built code left out what was sent before the stall. That made "today doesn't pass" too low in every row, and the worst combination for 20 minutes and 1 s read 0.3% in place of 0.6%.) A second program, written apart and without the model's time slices, gives the worst combinations within 1 point. Leaving out the largest missing record, and not the largest sent, raises an average by 0.04 points at most, and a single combination by 2.7 points at most (1.3% to 4.0%), or by 3.3 where stalls take 0.5% of the time.

**With stalls of up to 0.3 s no verdict changed,** apart from bursts that the link can't carry in time (cases 2 and 3 below). With one longer stall in the step, up to 50,000 records a second, mixed sizes:

| Step | One stall of | Today doesn't pass | Loses its pass, average | Worst combination |
|---|---|---|---|---|
| 20 min | 1 s | 2.5% | 0.01% | 0.6% |
| 20 min | 2 s | 2.6% | 0.09% | 3.0% |
| 20 min | 5 s | 3.5% | 0.46% | 10.1% |
| 2 min | 1 s | 9.0% | 0.10% | 2.2% |
| 2 min | 2 s | 36.3% | 0.67% | about 12% |
| 2 min | 5 s | 68.8% | 0.58% | 6.1% |

Today's rules don't pass 2.4% of these 20-minute steps and 3.4% of the 2-minute ones even without a stall. Most of them are one mix: log-normal sizes in bursts of 100 at 5,000 records a second, where over 1% of the records take longer than `p99Ms` in every step.

**On realistic traffic** the rules took no pass from a step that had no stall put into it. ShadowTraffic made orders, bursts of change events and batches of documents. 1x and 2x ran live in shadow mode, then 1x, 2x and 4x of 20 recorded minutes (956,067 records, 0.44% of them over 40 kB, with 29% of the bytes), on a lab with one broker. All five steps passed, and no byte rule spoke. In a simulation that put one stall at thousands of positions of that recording, the byte rules took the pass of a 20-minute step only with a stall of 5 s at 1x, in 0.4% of the positions, and that of a 2-minute step in 2.0% at most, averaged over the recording's ten stretches of 2 minutes (4x, a stall of 2 s). In the worst of those stretches it was 7.3%. Then the broker was paused for 2 s in two steps of 2 minutes, at two moments picked with the simulation: one where it said that the rules take the pass, and one where it said that they don't. Both steps came out as it said. The first failed by rule 1 alone: 81 records with 3.5% of the bytes came too late, against 75 and 3.1% in the simulation. Two moments picked like that say that the simulation fits, and nothing about how often a pass is lost.

The healthy cases that lose the pass:

1. **A burst of documents that meets a stall of over 1 s** (rule 1, fail). Worst: 100 documents of 100 kB at a time and one 5 s stall in 20 minutes, 10.1%. Documents that come one by one: 0.4% at most in 20 minutes, 2.8% in 2.
2. **A burst larger than the link or the 32 MiB buffer takes in 1 s** (rule 2, inconclusive), with no stall. 100 documents of 1 MB at one moment: 0.08% of steps at 500 records a second, 5.3% at 5,000, 89% at 50,000.
3. **A distant cluster** (rule 1, fail), with no stall. A partition gets at most 5 batches in a round trip. At 50 ms, bursts of 100 documents of 100 kB failed 1,828 of 2,000 steps; at 20 ms, bursts of 200 failed 3 of 2,000. One thing brings it nearer, and the model doesn't have it:
   - **Without idempotence** (`idempotent: false`, which `acks: 1` and `acks: 0` need) franz-go keeps one request open to a broker, and not 5. So the limit starts about 5 times nearer. In a simulation of 12 ms with 100 documents of 100 kB, the last was acknowledged after 1,254 ms in place of 286, and 18.2% of the bytes were late in place of none.

   Understudy's own reading did that too, before D10: where 5 batches hold more than 1 MiB (a `batchBytes` over about 200 kB), documents that were acknowledged in time were read too late. In a simulation of 50 ms with 30 documents of 1 MB, all were acknowledged within 452 ms, and 38.7% of the bytes counted as late. With D10 none did in simulations of 50 and 100 ms, without a limit on the line and at 1 Gbit/s. With TCP's slow start simulated too, that held at 50 ms; at 100 ms 33 to 60% were still late, in place of 77 to 80%. At 100 Mbit/s the line alone makes about two thirds of them late.
4. **A 2-minute step whose buffer is full when it ends** (rule 3, fail): about 2.5% at most, where today's rules already don't pass 95%. A few more where today's pass over 80%: 23 of 10,000 steps in one combination.

Two more can fail without the cluster's fault, when sizes differ and the window ends at the wrong moment. Today's rules don't pass such steps either, but mostly call the first inconclusive. The model doesn't have them. They were measured with the real `Producer` and a socket that acknowledges, or worked out from that:

5. **A source that stops and then delivers everything at once** (rule 3, fail). Its backlog fills the buffer. After a stop of 10 s, with a cluster that takes 3 times the load, a sender was up to 3.0 s behind, and caught up 3 s after the source came back. To be over the limit there, a stop has to last more than 39 s in a 20-minute window, or 6.6 s in one of 2 minutes.
6. **Understudy that can't empty its own buffer** (rule 3, fail). With 4 million records a second due, and each answered at once, a sender was 5.4 s behind after 6 s. Today's rules fail most such steps already, because the p99 time to ack is over `p99Ms`.

**A source that is only late isn't one of them.** 30 s late, with 10,000 records a second on each of 12 partitions, it would have been "4.5 s behind" after 2 minutes, over the limit of 2.2 s, if every call to `Produce` counted (measured over 8 s and extended). Counted only while the buffer is full, it is under 0.01 s.

Cases 2 and 3 aren't chance: whoever has such bursts loses the pass at every step. **Call:** accepted. Those documents do take over 1 s, and the report says so.

**A `p99Ms` above 1,000 raises the limit on arriving (rule 1), for every record, and not the one on sending (rule 2), which stays at 1 s.** So it helps where a stall or the distance makes documents arrive late, not always in full, and never in case 2: **for a burst that the link or the buffer can't take in 1 s no setting helps, and the step stays inconclusive.** Share of steps of 20 minutes that lose their pass, 2,000 steps each:

| Burst, no stall | `p99Ms` 100 | 2,000 | 5,000 |
|---|---|---|---|
| Case 2: 100 documents of 1 MB, 50,000 records a second | 88% | 87% | 88% |
| Case 2: 200 of 1 MB | 99.6% | 99.8% | 99.6% |
| Case 3: 50 ms away, 100 of 100 kB | 92% | 0% | 0% |
| Case 3: 20 ms away, 500 of 100 kB | 100% | 29% | 31% |

The steps were drawn anew for each column, so columns that differ by 2 points or less differ by chance. A burst that meets a stall, as in case 1, fell from 18.5% to 0.35% at 5,000 (40,000 steps).

**One size:** no verdict and no reason changed, in 4,000,000 random cases for all three rules.

**Sizes that differ a little,** such as 200 to 210 bytes, are judged by rule 3. A cluster that stops for the last 14 s or more of a 20-minute window at 5,000 records a second of about 20 kB passes today. It then fails, where the same stop in the middle is inconclusive. **Call:** fail, because at the end the waiting itself is known, and it was for the cluster. With "inconclusive", a cluster that took no documents for the last five minutes would only be "inconclusive" too.

**Time and memory:** about 61 ns a record with one sender, 0.6% of one core at 100,000 records a second: 54 ns for the rules as they were modelled (227 to 281 ns), 3 ns for the two histograms of sizes and 4 ns for watching the buffer. More with several senders on a busy machine: twelve at once need about 50 ns for the buffer's two counters. About 2.1 kB more for each second of a run, and about 6 MB while it runs.

## Known limits

For STATUS.md, with what a user sees:

- **The last 1 s + 1% of a window can hide any number of bytes.** 1 GB due 12 s before the end of 20 minutes and never sent passes. "Behind at the end" shows the time.
- **With a `p99Ms` above 4,200 more of a window's end isn't judged.** A step is judged 4.2 s after its window. What was sent in the last `p99Ms` − 4.2 s, rounded up to whole seconds, can still arrive in time then, so rules 1 and 2 leave it out: about the last 26 s with 30,000. With keep-up, the run's note on bytes says so. Rule 3 and the rules on records still see those seconds.
- **A cluster that stalls just before the window's end can go unseen by rule 3,** when Understudy itself can only catch up at less than about twice the load: a busy sender, or a reader whose read-ahead has run dry (D3). Today's rules pass those steps too.
- **Rule 3 names where Understudy was furthest behind,** not whose records weren't acknowledged: all senders share one buffer.
- **A burst that the link or the 32 MiB buffer can't take in 1 s makes a step inconclusive, and no setting changes that** (case 2 above).
- **A burst of large records can fail a step on a distant cluster that is healthy.** The line, TCP's windows, and the producer's 5 open requests to a broker (one, with `idempotent: false`) hold it back. The observer's reading no longer should: in a replay it asks for up to 8 x `batchBytes` from a partition at a time, at least 1 MiB and at most 50 MiB. Simulations say so; no run had a distant cluster. Understudy's own consumer group still asks for 1 MiB, so there its lag can grow under a steady load and make a step inconclusive: in a simulation of 50 ms and 40 MB/s on one partition it was 604 records behind after 30 s, and the observer 6. `target.consumers.members: 0` turns the group off.
- **With a raised `batchBytes`, small records wait longer behind a burst.** All records of a fetch count as read when its last byte is here. In a simulation of 10 ms and 1 Gbit/s, with 30 MB at once every 5 s, the p99 of the small records went from 67 to 137 ms, which is over the default `p99Ms` of 100. And it costs memory: franz-go holds up to one fetch of 50 MiB for each broker, and what it decompresses to. With 1 MiB a partition that took 50 partitions of a broker; with a `batchBytes` of 1,100,000, 6 reach it. In a simulation with 12 partitions a broker and zstd to a fifth, the heap grew by 345 MiB with one broker and by 1,039 with three, in place of 72 and 206, the simulated brokers' own copies included. With the default `batchBytes` nothing changes.
- **On a line too slow for one fetch in 10.5 s, the observer never gets on, and nothing says why.** franz-go gives such a fetch up and asks for the same again. After a backlog one fetch holds up to 8 x `batchBytes` (at least 1 MiB) of each partition, 50 MiB at most, which needs 40 Mbit/s for each broker that shares the line. In simulations with a `batchBytes` of 1,100,000 it happened at 10 Mbit/s and not at 15 with large records on one partition, at 30 and not at 50 with large records on 12, and at 50 and not at 80 with large records on 36 partitions of three brokers. From then on no step passes, also at a load that the line carries easily, and no-loss is inconclusive. With the limit of before, the observer caught up in each of these.
- **Observe mode asks for at most 1 MiB from a partition at a time.** On a distant cluster with large batches it can read them late.
- **When the buffer is full and nothing is ever acknowledged again, the step doesn't end,** so no rule speaks. The sender waits for room until the run is stopped, as it does today.
- **Large records that arrive between `p99Ms` and 1 s don't fail a step.** The table shows their share.
- **Whose queue it was isn't known.** Latency counts from Understudy's send, so waiting in its own producer for one of the 5 open requests to a broker (one, without idempotence) reads as the cluster's. This is older than this work. "Behind at the end" has the same limit: a buffer that Understudy itself can't empty, or that a source's backlog filled all at once, reads as a slow cluster.
- **A spike in one of many partitions can go out late,** because the reader splits its 256 MiB evenly over them. Over 1 s late, the step is inconclusive.
- **Pauses:** preflight's warning and the step's reason count held records, not bytes.
- **Catch-up's backlog, broker-loss's p99 for each second, and shadow's lag and fetch cap** count records.
- Headers aren't in the counts of bytes. They are in the check for records that are too large.
- **A record that is 1 to 3 bytes over what fits is never sent,** although franz-go would take it from produce version 9 on. At the default `batchBytes`, and without a key or headers, those are values of 130,997 to 130,999 bytes. A run whose records all have such a size was judged before, and is inconclusive now. The value that its reason names is enough.
- **With a `batchBytes` over 33,554,432, a record whose batch needs more than that is never sent,** although franz-go would take some of them: it counts only key, value and headers in its buffer. Without a key or headers, those are values of 33,554,355 to 33,554,432 bytes.

## Docs (D9)

| File | Slice | Change |
|---|---|---|
| README, new section "Record sizes" after "Traffic conditions" | A | `Each record is replayed at its own size. One that doesn't fit target.producer.batchBytes (131,072 bytes by default, before compression) is never sent. Such records are counted apart, the step is inconclusive, and its reason names the value to set. A record that needs a batch of more than 33,554,432 bytes is never sent, whatever batchBytes says. If the cluster then refuses records, raise max.message.bytes on the replay topic.` |
| README, "Shadow mode", "A tail that falls behind is caught" (`:61`) | A | `A step's scheduled count is the copies it fetched that were due in the window, without those too large to send, plus M × the growth of its lag behind the source over the window.` What follows stays |
| README, "Record sizes" | B | A second paragraph: `A few large records can hold most of the bytes, and a limit on 99% of the records can't see them. So keep-up judges bytes too. A step doesn't pass when over 1% of its bytes were sent more than 1 s late, or didn't arrive within 1 s of their send (or within thresholds.p99Ms where that is longer). The largest of these records is left out, so a single record never fails these checks. When all records have one size, these checks change nothing. A burst of large records can need more than 1 s to arrive on a healthy cluster that is far away. A thresholds.p99Ms above 1000 raises that limit, for every record, and can help there. It doesn't raise the one on sending: for a burst that the link, or Understudy's 32 MiB buffer, can't take within 1 s no setting helps, and the step stays inconclusive.` |
| README, "Same data, same conditions" (`:98`) | A | `is schema 13` becomes `is schema 13 or 14` |
| README, commands, `init` (`:178`) | D | `finds the topics' busiest 20 minutes by number of records` |
| STATUS, new item after `source.conditions` (`:17`) | A | `Record sizes: a record that doesn't fit target.producer.batchBytes is never sent; it is counted in run.json (schema 14, replay.too_large and steps[].send.too_large), makes the step inconclusive, and is named with the value to set. One that needs a batch of more than 33,554,432 bytes is never sent, whatever batchBytes says. A rerun repeats the original's batchBytes, so raising it needs a new run. Keep-up judges counts of records only: a few large records can come late, or not at all, without failing a step.` |
| | B | Its last sentence is replaced by: `Keep-up judges bytes as well as records (ADR-0005): at least 99% of a step's bytes must go out no more than 1 s late and arrive within 1 s, or within thresholds.p99Ms where that is longer, the largest late or missing record left out, unless an even larger share of its records didn't; and at a window's end no partition may be more than 1 s plus 1% of the window behind because of missing acknowledgements, unless all records have one size. steps[].volume holds the counts, and the report a table, Record sizes.` Then the Known limits above, as sub-items |
| | C | `The page charts bytes per second.` |
| STATUS, `report` and `rerun` (`:42`, `:43`) | A | `schema 12 and 13` becomes `schema 12 to 14`; `other than 12 or 13` becomes `other than 12, 13 or 14`; `(schema 13; older folders, …` becomes `(schema 13 or 14; older folders, …` |
| | B | In "Reported, not refused": `an original that was judged by counts of records only;` |
| STATUS, `init` (`:33`) | D | `Counts are records, not bytes, so the busiest window by bytes can be another: init says so and points to the brokers' bytes-in graph. It warns when the logs' records are at least 1.4 times as large on average as the window's first ones. That misses short bursts, a few large records, a job that ran once in a long log, and with a compacted topic among the chosen ones possibly any difference, because its log has fewer records than offsets. The warning needs READ and DESCRIBE_CONFIGS on the topics and DESCRIBE on the cluster, and isn't given on tiered storage. A log cut by DeleteRecords, as Kafka Streams cuts its repartition topics, can bring a wrong one: its start can lie inside a segment whose whole size counts. …` The sentence on transactional topics stays |
| `docs/comparison.md`, "pass/fail verdict per step" (`:12`) | B | After the first sentence of Understudy's cell: `It judges bytes as well as records, so a few large records that come late or not at all keep a step from passing too.` |
| `docs/adr/0005-judge-bytes.md` | B | New, below |
| README, "Record sizes", a last sentence; STATUS, Known limits | D10 | What raising batchBytes costs; the four limits on distance, small records, slow lines and observe mode |

```markdown
# ADR-0005: Keep-up judges bytes as well as records

**Status:** Accepted
**Date:** 2026-12-29
**Deciders:** the maintainer

## Context

Keep-up passes a step when 99% of its records were sent on time, acknowledged and read back,
and when their p99 latency is under the threshold. Each of these counts records. Where sizes
differ, the largest 1% of the records can hold most of the bytes. On a lab, 0.75% of the
records held 82% of the bytes. None of them was acknowledged, and the step passed.

A second gap is next to it. When the producer's buffer is full, a sender waits for the
cluster's next acknowledgement. What falls due meanwhile is in no count, and small records
still get through and keep the counts healthy.

## Decision

1. **The same 99%, once more over the bytes.** For the records sent in a step's window, a step
   doesn't pass when over 1% of the bytes were sent more than 1 s late, or weren't read back
   within 1 s of their send (or within `thresholds.p99Ms` where that is longer).
2. **The largest of the missing records is left out of their bytes,** so a single record never
   fails these checks. It has to be a missing one: a larger record that arrived must not
   excuse others that didn't.
3. **The missing bytes must also be a larger share than the missing records.** Otherwise the
   rules on records decide. So with one record size nothing changes.
4. **1 s, not `p99Ms`.** That threshold is the user's limit for 99% of the records. A burst of
   documents needs longer on a healthy cluster, because a partition has at most 5 requests
   open (one without idempotence). The share over `p99Ms` is reported and not judged.
5. **At the window's end, no partition may be behind by more than 1 s plus 1% of the window**
   because it waited for acknowledgements. That is as strict as the rule for the middle of a
   window. Waiting counts only while the producer's buffer is full, so that a late source isn't
   taken for a slow cluster. It isn't judged when all records of the run have one size.
6. **Today's rules on records don't change.** The new ones come after them and have no setting.

Rejected: a p99 weighted by bytes (another number than the p99 even for equal sizes, and a few
records decide it); bytes acknowledged in the window against bytes due in it (a burst on the
window's edge fails a healthy step); a separate latency for "large" records (every definition
of large misses a case); showing the bytes without judging them.

## Consequences

- A step near the limit can fail where it passed before, when sizes differ. A run made before
  schema 14 keeps its stored verdict; a rerun of it warns.
- Some healthy clusters lose a pass. In a model that was run on the built code, for steps of
  20 minutes with one stall, it was 0.01% of the steps at 1 s, 0.09% at 2 s and 0.46% at 5 s,
  and 10.1% in the worst combination of sizes and rate.
- Bursts that need more than 1 s lose it at every step. Where a distant cluster makes them
  arrive late, a `thresholds.p99Ms` above 1000 can help. For bursts that the link or the
  producer's buffer can't take in 1 s, no setting does, and the step stays inconclusive.
- What was due in the last 1 s plus 1% of a window can still be missing without failing it,
  and more with a `thresholds.p99Ms` above 4200. A cluster that stalls just before the end can
  also go unseen when Understudy itself catches up at less than about twice the load.
- The producer's buffer can also be full because a source delivers a backlog all at once, or
  because Understudy itself can't empty it. If a window ends then, the step fails, and its
  reason names the cluster.
- `run.json` holds the counts for each step (schema 14), so the report can show what was judged.
- These limits are fixed. Changing one needs a new schema version, like keep-up's others.
```

## Tests

Each unit test is seen failing first, then its mutant is KILLED. Live tests use topics with the prefix `understudy-it-`, and at most 1 MB/s when records are large.

| Slice | Test | Mutant |
|---|---|---|
| A | The size check against franz-go's own refusal, live: every value size around the limit, with and without headers, as a client's first record and after others. None that franz-go refuses gets past; at most 3 bytes are given away | the 65 bytes changed |
| A | A record too large: `scheduled`, `sent` and the bytes are without it; counted by the second it was due; mirror, and each copy in shadow | not taken back from `scheduled`; now for the time it was due, in both senders |
| A | A pause with a record too large among those it holds, in mirror and in shadow: its `records` are without it | the size not asked, in each |
| A | One in the window: inconclusive; with a produce error too: fail, both reasons. One only in the warmup, in catch-up or in the event: the note, the page's line and no-loss's clause, and no reason in a step. Over 33,554,432: the other text, in the reason and in the note. Every record too large: that reason alone, in shadow also when the tail's lag shrank or grew by 1% of what was due; over 1%, `fell behind schedule` and the tail's reason too. None of the others sent: their own reason stays | each condition inverted; the tail's part left in |
| A | One, many, with and without the clauses about 1x and failed sends | singular and plural swapped |
| A | `report` takes 12 to 14 and `rerun` 13 and 14; 15 is refused by both; the 12 golden folders of schema 12 stay `same` | a schema dropped |
| B | Each count: sent, late, acknowledged, read before its acknowledgement, never read; at the limit and 1 ms over it; a second that isn't settled; the window's last second in a finished step | each comparison; the second of the event for that of the send; the window's end in place of now |
| B | `left_out`: none, one and many missing, with larger ones that arrived, from live and from packed histograms; the late ones | the largest record sent; each histogram not filled |
| B | Rules 1 and 2 at the limit and one record over it; two problems at once; one late record of 10 MB passes; 400 of 50 kB missing fail beside one of 25 MB that arrived; acknowledged and never read is inconclusive, and its reason names all that is missing; rule 2 with throttling, with slow acks and with neither; today's reason for late records beside rule 1, failed and inconclusive; rule 1's inconclusive reason beside a produce error and beside rule 3; the same share of the bytes as of the records; a small record never acknowledged beside large ones never read; late, where nothing was measured or today's rules found the records late too | no record left out; the share of the records ignored; each of that reason's two counts; the ending kept beside a failure, and dropped without one, in each of the two reasons; a rule that is silent where today's found something |
| B | **One size: 200,000 random cases through the real `judge`,** all three rules, up to 40 s behind at the end: same status, same reasons. The test counts the cases that would have changed without the exception, and fails if there is none | the exception dropped |
| B | Rule 3: 13.000 s passes and 13.001 s doesn't; beside late records it fails the step, beside a broker's failure it is silent; a wait counts for no more than it lasted; one wait of 300 s, and waits of 11 s and of 0.9 s all along; a wait only after the end isn't counted, and neither are waits that were made up for, also with a source 20 s or 30 s late; **a source 30 s late, through the real `Produce`: 40,000 calls count as no wait;** one record more than the buffer holds, by its bytes, its headers and its number, does; twelve senders that reach the last room at once: every wait counts; **a large record stuck since the warmup,** when the window has small ones only | late records taken for a failure; the time since a record was due, or a fixed one, for its wait; the sizes taken from the window; the longest single wait used; the time with nothing to take not taken off; every call counted; each of the buffer's two limits doubled |
| B | The table: one and two "Later than" columns, a limit of 1.5 s, one size, nothing sent, `one_size`; the same cells in both files; an older folder without it, `report.md` unchanged | the plain share printed |
| B | The rerun's warning: schema 13, and schema 14 without `volume`; none for one with it; its place after the note on partition counts | the condition inverted; the warning before that note |
| C | The panel in mirror, shadow and observe, with no point, and in an older folder; the row at 0.42%, and at 1.10% with 1.23% of the records; `make html-smoke`, also with a run over midnight and megabytes a second | the wrong series; the bar kept; a range that keeps to one line on paper |
| D | The planted shapes of D6 as fake answers: ratio, text, 1.40 fires and 1.39 doesn't; each case without a warning; a typed start gets no new line; the reads are counted and are those of today | the plain mean over partitions; the 61 bytes of a batch header left out |

`internal/seedtest` (slice B, about 75 lines, imported by tests only) writes windows with a known total of bytes: `Same`, and `Mixed` with a few large records among small ones. Values are random, so that compression can't change them. `Mixed` is used at 0.5% large records, where the rules on records can't see them, and at 1.5%, where they do.

**Live, in slice B,** 1x on the lab, `p99Ms` 2,000. A refuser in the producer's own connection holds back the large records; the cluster isn't touched:

| Run | Today | Must be |
|---|---|---|
| Large records never acknowledged | pass | fail, rule 1 |
| Large records refused for the first 15 s | pass | fail, rule 1 |
| Large records refused from the run's start, with a warmup that fills the 32 MiB | pass | **fail, rule 3 alone** |
| A source slowed until the large records go out over 1 s late | pass | inconclusive, rule 2 |
| The same mix, all land | pass | pass |
| One size | pass | pass, no byte reason |

All of them passed on the 3-broker lab at `d52b28a`, in 4 min 39 s, each with exactly the reasons its test names. The first row is two runs, with 0.5% and with 1.5% of the records large: today's rules pass only the first. "Today" comes from the same step, judged without its bytes. What they gave:

- **0.5% never acknowledged:** 133 of 26,600 records missing, with 85.8% of the bytes. **1.5%:** 399 records, with 85.9%.
- **Refused for 15 s:** 50 records too late, with 32.2% of the bytes.
- **The buffer full:** 29.8 s behind at the window's end, where 1.2 s is the limit, and no other reason.
- **The slow source:** 47 of 20,857 records sent late, with 55.1% of the bytes.
- **All land:** sent, acknowledged and read are the same number of bytes.

**Existing tests that change:** those that pin schema 13, the list of schemas, or the golden page; those that build a `Producer` without `batchBytes`; `TestFixedLimits`, which gets the byte rules' limits.

## Slices

One pull request each, off `main`, in the order A, B, C. D can go at any time, also together with A. Sizes are estimates without tests.

| | Holds | Size | True by itself, because |
|---|---|---|---|
| **A. Too large to send** | D1; schema 14 with both `too_large` fields; the texts marked A; `init`'s comment, the example and the config schema | 110 lines | It corrects a false blame, and STATUS says that keep-up still counts records only |
| **B. Judge the bytes** | D2, D3, the table, the notes, the rerun's warning, `seedtest`, ADR-0005 | 430 lines, and 75 of `seedtest` | The rules, their explanation and the numbers behind them come together |
| **C. Show it on the page** | the chart's panel, the row in the limits | 40 lines | It draws what `run.json` holds, and changes no verdict |
| **D. `init`'s words** | D6 | 60 lines | It needs none of the others |

A comes before B, because a window with documents can't be replayed as long as one record over the limit fails the step.

**Before B is merged:** the numbers under "What it costs a healthy cluster" are shown and accepted, and the live runs above have passed.

## Not proven yet

- Nothing here ran against a cluster that failed large records by itself, apart from a lab broker that was paused for 2 s.
- The model has no source that is late and no work of Understudy's own, only batches of a client with idempotence, and no limit on what the observer reads in a round trip. The figures for these come from simulations of single cases.
- D10 was tried in simulations only, with a fake cluster in one process. That a fetch's limit is what holds back a real distant run isn't shown: a broker's socket buffers (100 KiB by default) can do it first. TLS, replication, loss and quotas weren't simulated.
- No run had a distant cluster, or large records with a `p99Ms` above 4,200.
- `init` has run its warning on one planted shape, a nightly job (D6). The table of shapes there was worked out from planted batches.
- Not run live with the rules: catch-up and broker-loss with mixed sizes. With large records, shadow mode ran once and rates above 1x in two runs, all on made-up traffic and a lab with one broker.

## Follow-ups (not in these slices)

1. Judge rule 3 for one size too. Then a cluster that stops in a window's last seconds can't pass there either, but verdicts for one size change.
2. Lend unused read-ahead to a partition with a spike.
3. Tell waiting in Understudy's producer from the cluster's own time, from each request's timing.
4. Bytes in the warning and the reason about pauses.
5. A generator workload with mixed sizes for the lab's live traffic.
6. Judge a step `p99Ms` after its window where that is longer than 4.2 s, so that no second is left out. That needs an upper bound for `p99Ms` first: a run would wait that long after each step.
