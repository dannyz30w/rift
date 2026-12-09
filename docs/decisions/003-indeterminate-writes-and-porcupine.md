# ADR 003: Atomic Monotonic Timestamps, Indeterminate Writes, and Porcupine Scope

- **Status:** Accepted
- **Context:** Concurrent vector DB writes during crashes and partitions often fail with timeouts, EOFs, or partial-replica errors after reaching one or more replicas. Additionally, weakly ordered CPUs can invert timestamps without atomic synchronization.
- **Decision:**
  1. `internal/history.MonotonicClock` uses an `atomic.Int64` compare-and-swap loop over monotonic nanoseconds since harness start so timestamps never go backward across goroutines.
  2. Every write error except explicit pre-DB validation rejections (`ErrDefinite`) is recorded as `ErrClass = "indeterminate"`.
  3. Before passing a history to `porcupine.CheckOperationsVerbose`, indeterminate writes have `Return` extended to `maxReturn + 1000` (end of history), definite failed writes are dropped, and non-`ok` reads are dropped.
  4. Porcupine is executed per key (`Partition` by `Key`) only when the experiment's cited guarantee claims promise reading the latest acknowledged write.
- **Consequences:** Eliminates false-positive linearizability failures caused by unknown-outcome writes while producing focused `porcupine_key_<k>.html` visualizations for genuine anomalies.
