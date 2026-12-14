# 0004. Inject faults with a local process and an in-repo proxy

Status: accepted

## Context
The PRD names Docker, Testcontainers and Toxiproxy. None is available in the environment where this was built.

## Decision
Chaos scenarios start `redis-server` as a child process (SIGKILL and restart on the same port for S9) and delay replies through a small TCP proxy in `bench` (S10). Integration tests do the same.

## Consequences
- Everything runs with only `redis-server` on the PATH, locally and in CI.
- The proxy delays replies only; it does not model packet loss, resets or partial writes. Toxiproxy or a container runtime could replace it without changing the scenarios' meaning.
- A restarted Redis comes back empty; recovery numbers include fresh buckets.
