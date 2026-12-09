#!/usr/bin/env bash
set -euo pipefail

# Proves Milestone 3 invariant:
#   Peer-only iptables DROP rules isolate node1 from node2/node3 while
#   host client HTTP traffic to all three nodes stays connected.

go run ./cmd/rift verify-partition --target qdrant --compose deploy/qdrant.yml
