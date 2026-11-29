# ADR-0003: E2E latency is measured on one clock

**Status:** Accepted
**Date:** 2026-11-29
**Deciders:** Jeremy Hogan

## Context

Passive E2E latency is `receive time − CreateTime`. The producer stamps CreateTime at
`send()` with its own host clock, and the observer reads the receive time from its own.
When those are different clocks, the result includes the offset between them. Nothing in
Kafka can remove that afterwards.

Ways to deal with it, best first:

1. **One clock.** The generator and the observer run in the same OS instance, so both
   times come from one kernel clock and the offset is zero by construction.
2. **A shared hardware clock.** On IBM Z, LPARs on one CPC read the same TOD clock and STP
   keeps CPCs in step. A generator LPAR and an observer LPAR can share time at microsecond
   level, if Linux syncs to STP. This is unverified on our hosts. PTP is the equivalent
   elsewhere, where it's offered.
3. **Measure and bound.** Each host measures its offset against the same NTP server, and the
   error bar is the sum of both offsets and their uncertainties. Over a WAN this is
   millisecond-level at best. It is the only option when the producers aren't ours:
   production traffic, or a Cluster Link from production.

## Decision

1. **Single-clock is the default topology for any run whose E2E is gated.** The generator
   and the observer run on one "test host". That host is isolated from the brokers, as
   ADR-0002 requires.
2. **"Same machine" means the same kernel clock.** Containers on a Linux host share the
   host clock. Docker Desktop's Linux VM does not share the macOS clock, so on a Mac the
   observer runs as a container in the same VM as the generator.
3. **The target declares the generator's placement** (`placement.generator`), and the run
   checks it in band. With one clock, E2E can't be below the observer's round-trip floor to
   the broker. A minimum below that floor fails the single-clock claim. The check is
   one-sided: it catches a generator clock running ahead of the observer, not one behind.
4. **Cross-clock E2E is still reported,** with its offset bound, but it never gates a step
   and never feeds a ratio. Broker-side gates use no cross-host clocks, so they're
   unaffected.

## Consequences

- E2E then includes the network in both directions between the test host and the
  brokers. On a LAN that's sub-millisecond and the same class on both platforms, and the
  network path is recorded. Over a WAN it dominates. That is correct, but it's then
  measuring the WAN, and the report says so.
- The generator now contends with the observer, not with the brokers. Test-host CPU and
  the observer's poll-busy ratio show when either side is saturated.
- M1 uses the laptop's Docker VM as the test host for both the local and the Linode runs.
  From M2, sizing runs use a test host near the cluster: a second Linode in the same
  region, or a separate LPAR on Z.
- A later option, opt-in because it needs a write ACL: a low-rate probe topic with
  `message.timestamp.type=LogAppendTime`. The produce response returns the broker's append
  time, which bounds the broker-versus-observer offset to RTT/2 + 0.5 ms without NTP.
