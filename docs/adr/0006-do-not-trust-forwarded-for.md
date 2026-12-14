# 0006. Key requests by API-key header or TCP peer, not X-Forwarded-For

Status: accepted

## Context
A limiter needs a key per caller. `X-Forwarded-For` is set by the client unless a trusted proxy overwrites it, so using it lets any caller pick a fresh bucket per request.

## Decision
The default key is the `X-API-Key` header if present, else the TCP peer address. Behind a proxy, supply your own key function.

## Consequences
- Safe by default; behind a load balancer the peer address is the balancer, so everyone shares a bucket until a key function is supplied (documented).
- The API-key header is not authenticated: a caller can invent keys. Authenticate first if the limit protects against abuse.
