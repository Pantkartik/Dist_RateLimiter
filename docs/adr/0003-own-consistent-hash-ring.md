# 0003. Implement the consistent-hash ring in the repository

Status: accepted

## Context
Placing keys by `hash mod N` moves 80% to 94% of keys when a node joins (S8). A ring moves about 1/(N+1).

## Decision
Implement MurmurHash3 and a ring with virtual nodes (default 1024, chosen from S8: 256 did not always stay within 10% of ideal) rather than depend on a library, and compare against modulo and against Redis Cluster (S13).

## Consequences
- The implementation is tested against reference hash vectors and with property tests (only the new node's keys move on a join).
- Moved keys lose their bucket state (limit relaxed once for them). Redis Cluster migrates state with the slot but needs a cluster-aware client; S13 found no latency difference.
