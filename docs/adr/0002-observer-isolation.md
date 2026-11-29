# ADR-0002: The observer must not contend for broker resources

**Status:** Accepted
**Date:** 2026-11-28
**Deciders:** Jeremy Hogan

## Context

Understudy has to run anywhere: a laptop pointing at a remote cluster, a host next to
z/OS, or the same LPAR as the brokers. A measurement is only fair, though, if the
observer doesn't compete with the system it measures. The source spec doesn't say
this. Two effects make it matter:

- **The observer's CPU shows up as broker load.** On a shared LPAR, the observer's
  CPU counts toward the hyptop physical IFL figure and takes cycles from the brokers.
  The same is true of a pod scheduled on a broker node.
- **Decompression cost depends on the observer's architecture.** franz-go's codec
  libraries have amd64 and arm64 assembly and fall back to generic Go on s390x. This
  was checked for klauspost/compress v1.20.3 and pierrec/lz4 v4.1.33. Batch CRC32C is
  not affected, because Go's `hash/crc32` has s390x vector assembly. An observer on
  s390x therefore adds more client-side time to E2E latency than one on x86.

The x86 and Z runs happen **one after the other**, not at the same time. Benchmarking
both architectures simultaneously is out of scope.

## Decision

1. **Isolation is required for ratio-grade runs.** The observer must share no compute
   with any broker or KRaft controller:
   - **Host, LPAR or VM:** it does not run on a broker or controller host.
   - **IBM Z:** it is not in the broker LPAR. It runs in a different LPAR with its own
     dedicated IFLs, or on another machine, and does not draw from the brokers'
     shared IFL pool.
   - **x86:** it is not on a broker host, nor (where known) on a VM on the same
     hypervisor host.
   - **Kubernetes / OpenShift:** the observer pod carries a *required* pod
     anti-affinity against broker and controller pods
     (`requiredDuringSchedulingIgnoredDuringExecution`, with
     `topologyKey: kubernetes.io/hostname`).

   Two residual sharing effects are recorded as facts but don't block a run:
   - The observer and brokers are on the same CPC or machine, which shares caches
     and memory bandwidth.
   - The observer and brokers share a network path.

2. **The run checks isolation instead of trusting it.** Preflight compares the
   observer's identity with each broker's agent fingerprint:
   - hostname and machine-id;
   - on s390x, the `/proc/sysinfo` LPAR name and CPC sequence code;
   - on Kubernetes, the node name.

   The outcome is one of three:
   - **Any match:** the run is tagged **contended**. It still reports headroom, but
     `compare` refuses to compute a ratio from it.
   - **No agents to compare with:** the declared placement is used, and the report
     says **"isolation declared, not verified"**.
   - **Verified separate:** the run is tagged **isolated**.

3. **E2E comparisons need the same observer platform.** When two runs' E2E latencies are
   compared, both must come from the same observer platform (architecture and machine
   class). Running them in sequence on one machine satisfies this. Broker-side capacity
   gates do not depend on where the observer runs, so they are unaffected.

## Consequences

- **Same-LPAR placement still works,** but only for watching headroom (Stages 2 and 3).
  It never produces a consolidation ratio.
- **Client POCs need an observer host that is isolated from the brokers** and can reach
  them over the network. If a client only allows access from the broker LPAR, those
  runs give headroom and not a ratio, and the report says so.
- **P2:** the fingerprint captures the identity fields (hostname, machine-id, LPAR name,
  CPC sequence code, Kubernetes node name).
- **P4:** preflight sets the contended / isolated / declared tag.
- **P7:** the example observer pod or Job manifest includes the required anti-affinity.
