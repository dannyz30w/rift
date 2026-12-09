# ADR 001: Pure `net/http` REST Adapters Instead of Heavy Client SDKs

- **Status:** Accepted
- **Context:** RIFT must pin every client goroutine explicitly to a single cluster node (`node1`, `node2`, `node3`), pass exact per-request consistency/ordering/wait/exact parameters, and distinguish pre-DB validation errors (`400`/`422`) from indeterminate in-flight/network errors (`5xx`, EOF, timeout).
- **Decision:** Implement both `internal/adapter/qdrant` and `internal/adapter/weaviate` directly over Go's standard library `net/http` client against the documented REST APIs rather than wrapping high-level gRPC/SDK clients that hide load balancing, retries, or error causes.
- **Consequences:** Zero external SDK bloat in `go.mod`, deterministic single-node pinning (`DisableKeepAlives` / explicit base URL per node, no silent retries), and transparent unit testing via `net/http/httptest`.
