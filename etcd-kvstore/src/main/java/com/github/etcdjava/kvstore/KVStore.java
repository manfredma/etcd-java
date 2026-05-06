package com.github.etcdjava.kvstore;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.etcdjava.raft.StateMachine;
import com.github.etcdjava.storage.LogEntry;

import java.io.IOException;
import java.util.*;

public class KVStore implements StateMachine {

    private final MVCCStore mvccStore;
    private final WatchManager watchManager;
    private final LeaseManager leaseManager;
    private final TxnProcessor txnProcessor;
    private final ObjectMapper mapper;

    public KVStore() {
        this.mvccStore = new MVCCStore();
        this.watchManager = new WatchManager();
        this.leaseManager = new LeaseManager(this::onLeaseKeyExpired);
        this.txnProcessor = new TxnProcessor(mvccStore);
        this.mapper = new ObjectMapper();
        // leaseManager 由 Spring @Bean(initMethod="start") 负责启动，
        // 此处仅保留以兼容非 Spring 使用场景（单元测试）
        leaseManager.start();
    }

    public void stop() {
        leaseManager.stop();
    }

    @Override
    public void apply(LogEntry entry) {
        try {
            KVCommand cmd = mapper.readValue(entry.getData(), KVCommand.class);
            switch (cmd.getType()) {
                case PUT:
                    applyPut(cmd);
                    break;
                case DELETE:
                    applyDelete(cmd.getKey());
                    break;
                case TXN:
                    txnProcessor.process(cmd.getTxn());
                    break;
                case LEASE_GRANT:
                    leaseManager.grant(cmd.getLeaseId(), cmd.getLeaseTtlSeconds());
                    break;
                case LEASE_REVOKE:
                    List<String> revokedKeys = leaseManager.revoke(cmd.getLeaseId());
                    for (String key : revokedKeys) applyDelete(key);
                    break;
                case LEASE_KEEPALIVE:
                    leaseManager.keepAlive(cmd.getLeaseId());
                    break;
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to apply log entry", e);
        }
    }

    private void applyPut(KVCommand cmd) {
        KeyValue prev = mvccStore.get(cmd.getKey());
        KeyValue kv = mvccStore.put(cmd.getKey(), cmd.getValue(), cmd.getLeaseId());
        if (cmd.getLeaseId() != null) {
            leaseManager.attachKey(cmd.getLeaseId(), cmd.getKey());
        }
        WatchEvent event = new WatchEvent(WatchEventType.PUT, kv, prev);
        watchManager.notify(cmd.getKey(), event);
    }

    private void applyDelete(String key) {
        KeyValue prev = mvccStore.get(key);
        KeyValue deleted = mvccStore.delete(key);
        if (deleted != null) {
            WatchEvent event = new WatchEvent(WatchEventType.DELETE,
                new KeyValue(key, null, deleted.getRevision(),
                    deleted.getCreateRevision(), deleted.getModRevision(), null, 0L),
                prev);
            watchManager.notify(key, event);
        }
    }

    private void onLeaseKeyExpired(String key) {
        applyDelete(key);
    }

    @Override
    public byte[] takeSnapshot() {
        try {
            Map<String, Object> state = new HashMap<>();
            state.put("kvs", mvccStore.getAllCurrentKV());
            state.put("revision", mvccStore.getCurrentRevision());
            return mapper.writeValueAsBytes(state);
        } catch (IOException e) {
            throw new RuntimeException("Failed to take snapshot", e);
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public void applySnapshot(byte[] snapshotData) {
        try {
            Map<String, Object> state = mapper.readValue(snapshotData, Map.class);
            mvccStore.reset();  // 先清空旧状态，避免已删除的 key 残留
            Map<String, String> kvs = (Map<String, String>) state.get("kvs");
            if (kvs != null) {
                for (Map.Entry<String, String> e : kvs.entrySet()) {
                    mvccStore.put(e.getKey(), e.getValue(), null);
                }
            }
            // 恢复快照时的真实 revision，避免 Watch sinceRevision 失效
            Object rev = state.get("revision");
            if (rev instanceof Number) {
                long snapshotRevision = ((Number) rev).longValue();
                if (snapshotRevision > mvccStore.getCurrentRevision()) {
                    mvccStore.setCurrentRevision(snapshotRevision);
                }
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to apply snapshot", e);
        }
    }

    // ---- 供 HTTP 层调用的查询方法 ----

    public KeyValue get(String key) {
        return mvccStore.get(key);
    }

    public List<KeyValue> getRange(String start, String end) {
        return mvccStore.getRange(start, end);
    }

    public List<KeyValue> getByPrefix(String prefix) {
        return mvccStore.getByPrefix(prefix);
    }

    public long getCurrentRevision() {
        return mvccStore.getCurrentRevision();
    }

    public WatchManager getWatchManager() {
        return watchManager;
    }

    public LeaseManager getLeaseManager() {
        return leaseManager;
    }

    public boolean processTxn(TxnRequest req) {
        return txnProcessor.process(req);
    }
}
