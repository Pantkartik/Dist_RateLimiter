package dev.distlimiter.spring;

import jakarta.servlet.http.HttpServletRequest;

/** Decides which bucket a request is counted against. Returning {@code null} exempts the request. */
@FunctionalInterface
public interface KeyResolver {

    String resolve(HttpServletRequest request);

    /**
     * The value of {@code headerName} if present, else the peer address. The peer address is the TCP peer, not
     * {@code X-Forwarded-For}: that header is client-controlled unless a trusted proxy overwrites it, so trusting it
     * by default would let any caller pick a fresh bucket per request. Behind a proxy, supply your own resolver.
     */
    static KeyResolver headerOrRemoteAddress(String headerName) {
        return request -> {
            String v = request.getHeader(headerName);
            return v != null && !v.isBlank() ? "key:" + v.trim() : "ip:" + request.getRemoteAddr();
        };
    }
}
