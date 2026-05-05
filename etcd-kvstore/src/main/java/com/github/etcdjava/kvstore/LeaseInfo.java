package com.github.etcdjava.kvstore;

import java.util.HashSet;
import java.util.Set;

public class LeaseInfo {
    private String leaseId;
    private long ttlSeconds;
    private long expireTimeMs;  // System.currentTimeMillis() + ttl * 1000
    private Set<String> keys = new HashSet<>();  // 绑定的 Key 集合

    public LeaseInfo() {}

    public LeaseInfo(String leaseId, long ttlSeconds) {
        this.leaseId = leaseId;
        this.ttlSeconds = ttlSeconds;
        this.expireTimeMs = System.currentTimeMillis() + ttlSeconds * 1000;
    }

    public long remainingTtlSeconds() {
        return Math.max(0, (expireTimeMs - System.currentTimeMillis()) / 1000);
    }

    public void keepAlive() {
        this.expireTimeMs = System.currentTimeMillis() + ttlSeconds * 1000;
    }

    public boolean isExpired() {
        return System.currentTimeMillis() >= expireTimeMs;
    }

    public String getLeaseId() { return leaseId; }
    public void setLeaseId(String leaseId) { this.leaseId = leaseId; }
    public long getTtlSeconds() { return ttlSeconds; }
    public void setTtlSeconds(long ttlSeconds) { this.ttlSeconds = ttlSeconds; }
    public long getExpireTimeMs() { return expireTimeMs; }
    public void setExpireTimeMs(long expireTimeMs) { this.expireTimeMs = expireTimeMs; }
    public Set<String> getKeys() { return keys; }
    public void setKeys(Set<String> keys) { this.keys = keys; }
}
