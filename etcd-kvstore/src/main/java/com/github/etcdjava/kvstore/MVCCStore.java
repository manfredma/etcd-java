package com.github.etcdjava.kvstore;

import java.util.*;

public class MVCCStore {

    // Key → 版本链（按 revision 升序）
    private final TreeMap<String, List<VersionedValue>> store = new TreeMap<>();
    // Key → createRevision（Key 首次创建时的 revision）
    private final Map<String, Long> createRevisions = new HashMap<>();
    // Key → 关联的 leaseId
    private final Map<String, String> keyLeaseMap = new HashMap<>();

    private long currentRevision = 0;

    public synchronized KeyValue put(String key, String value, String leaseId) {
        currentRevision++;
        List<VersionedValue> versions = store.computeIfAbsent(key, k -> new ArrayList<>());
        versions.add(new VersionedValue(currentRevision, value, false));
        if (!createRevisions.containsKey(key)) {
            createRevisions.put(key, currentRevision);
        }
        if (leaseId != null) {
            keyLeaseMap.put(key, leaseId);
        } else {
            keyLeaseMap.remove(key);
        }
        return buildKeyValue(key, versions, leaseId);
    }

    public synchronized KeyValue delete(String key) {
        List<VersionedValue> versions = store.get(key);
        if (versions == null || versions.isEmpty()) return null;
        VersionedValue latest = versions.get(versions.size() - 1);
        if (latest.isDeleted()) return null;
        currentRevision++;
        versions.add(new VersionedValue(currentRevision, null, true));
        keyLeaseMap.remove(key);
        return new KeyValue(key, null, currentRevision,
            createRevisions.getOrDefault(key, 0L), currentRevision, null);
    }

    public synchronized KeyValue get(String key) {
        List<VersionedValue> versions = store.get(key);
        if (versions == null || versions.isEmpty()) return null;
        VersionedValue latest = versions.get(versions.size() - 1);
        if (latest.isDeleted()) return null;
        return buildKeyValue(key, versions, keyLeaseMap.get(key));
    }

    /** 查询 [rangeStart, rangeEnd) 范围内的 Key */
    public synchronized List<KeyValue> getRange(String rangeStart, String rangeEnd) {
        List<KeyValue> result = new ArrayList<>();
        NavigableMap<String, List<VersionedValue>> sub =
            store.subMap(rangeStart, true, rangeEnd, false);
        for (Map.Entry<String, List<VersionedValue>> e : sub.entrySet()) {
            VersionedValue latest = e.getValue().get(e.getValue().size() - 1);
            if (!latest.isDeleted()) {
                result.add(buildKeyValue(e.getKey(), e.getValue(), keyLeaseMap.get(e.getKey())));
            }
        }
        return result;
    }

    /** 查询指定前缀的所有 Key */
    public synchronized List<KeyValue> getByPrefix(String prefix) {
        String end = prefix.substring(0, prefix.length() - 1)
            + (char)(prefix.charAt(prefix.length() - 1) + 1);
        return getRange(prefix, end);
    }

    public synchronized long getCurrentRevision() { return currentRevision; }

    private KeyValue buildKeyValue(String key, List<VersionedValue> versions, String leaseId) {
        VersionedValue latest = versions.get(versions.size() - 1);
        long createRev = createRevisions.getOrDefault(key, latest.getRevision());
        return new KeyValue(key, latest.getValue(), currentRevision,
            createRev, latest.getRevision(), leaseId);
    }

    /** 用于快照：获取所有当前有效的 KV（序列化用） */
    public synchronized Map<String, String> getAllCurrentKV() {
        Map<String, String> result = new TreeMap<>();
        for (Map.Entry<String, List<VersionedValue>> e : store.entrySet()) {
            VersionedValue latest = e.getValue().get(e.getValue().size() - 1);
            if (!latest.isDeleted()) {
                result.put(e.getKey(), latest.getValue());
            }
        }
        return result;
    }
}
