# ADR 005: Peer-Only Partition Isolation and Linux x64 `epochd` Clock Skew

- **Status:** Accepted
- **Context:** In Docker Compose on a single host, client requests from the Go harness arrive over the Docker bridge gateway. Naive `iptables -P INPUT DROP` inside a container severs client-to-node traffic as well as peer-to-peer traffic, turning a network partition into an unintended total outage.
- **Decision:**
  1. Attach one `alpine:3.23.8` `netfault` sidecar per database container (`network_mode: "service:<node>"`, `cap_add: [NET_ADMIN]`).
  2. Partition rules match **only** peer container IPs resolved via `docker inspect` (`-s <peerIP> -j DROP` / `-d <peerIP> -j DROP` in dedicated `RIFT_PARTITION` chains), never blocking the host gateway.
  3. Prove host-client reachability during peer partition with `deploy/verify_partition.sh` in CI before running partition experiments.
  4. Use `github.com/bkaznowski/epochd` (`faketimectl`) for Weaviate wall-clock skew (`W-06`) exclusively on Linux x86-64 CI runners (`weekly-clockskew.yml`), since Go binaries read wall time via vDSO directly and bypass `LD_PRELOAD`.
- **Consequences:** Partitions accurately model asymmetric 1-vs-2 split-brain where clients on both sides continue issuing reads and writes to their pinned nodes.
