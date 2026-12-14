# 0002. Measure latency open loop

Status: accepted

## Context
A closed-loop client waits for each response before sending the next, so a stalled server slows the load and its own stall disappears from the numbers (coordinated omission).

## Decision
Scenarios S4 onward send on a fixed schedule and take latency from each request's intended send time. Closed-loop numbers (S2, S3) are shown only for the admission question and flagged.

## Consequences
- p99 includes queueing during stalls. A generator that cannot keep the offered rate fails the run.
- Results depend on the load generator sharing the machine; documented in every report.
