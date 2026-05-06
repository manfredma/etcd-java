package com.github.etcdjava.kvstore;

import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;

public class LeaseManager {

    private final Map<String, LeaseInfo> leases = new ConcurrentHashMap<>();
    private final Consumer<String> onKeyExpired;  // 回调：通知 MVCCStore 删除 key
    private ScheduledExecutorService scheduler;

    public LeaseManager(Consumer<String> onKeyExpired) {
        this.onKeyExpired = onKeyExpired;
    }

    public void start() {
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "lease-checker");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleAtFixedRate(this::checkExpiredLeases, 500, 500, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        if (scheduler != null) scheduler.shutdownNow();
    }

    public void grant(String leaseId, long ttlSeconds) {
        leases.put(leaseId, new LeaseInfo(leaseId, ttlSeconds));
    }

    public void attachKey(String leaseId, String key) {
        LeaseInfo info = leases.get(leaseId);
        if (info != null) info.getKeys().add(key);
    }

    public void detachKey(String leaseId, String key) {
        LeaseInfo info = leases.get(leaseId);
        if (info != null) info.getKeys().remove(key);
    }

    public List<String> revoke(String leaseId) {
        LeaseInfo info = leases.remove(leaseId);
        if (info == null) return Collections.emptyList();
        return new ArrayList<>(info.getKeys());
    }

    public void keepAlive(String leaseId) {
        LeaseInfo info = leases.get(leaseId);
        if (info != null) info.keepAlive();
    }

    public LeaseInfo get(String leaseId) {
        return leases.get(leaseId);
    }

    private void checkExpiredLeases() {
        List<String> expiredIds = new ArrayList<>();
        for (Map.Entry<String, LeaseInfo> entry : leases.entrySet()) {
            if (entry.getValue().isExpired()) {
                expiredIds.add(entry.getKey());
            }
        }
        for (String leaseId : expiredIds) {
            List<String> keys = revoke(leaseId);
            for (String key : keys) {
                onKeyExpired.accept(key);
            }
        }
    }

    public Map<String, LeaseInfo> getAll() {
        return Collections.unmodifiableMap(leases);
    }
}
