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
  20 minutes with one stall, it was 0.01% of the steps at 1 s, 0.09% at 2 s and 0.48% at 5 s,
  and 10.7% in the worst combination of sizes and rate.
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
