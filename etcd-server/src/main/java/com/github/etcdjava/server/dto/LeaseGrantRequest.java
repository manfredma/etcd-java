package com.github.etcdjava.server.dto;

public class LeaseGrantRequest {
    private long ttl;

    public long getTtl() { return ttl; }
    public void setTtl(long ttl) { this.ttl = ttl; }
}
