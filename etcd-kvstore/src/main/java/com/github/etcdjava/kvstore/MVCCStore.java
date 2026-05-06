package com.github.etcdjava.kvstore;

import java.util.*;

public class MVCCStore {

    // Key → 版本链（按 revision 升序）
    private final TreeMap<String, List<VersionedValue>> store = new TreeMap<>();
    // Key → createRevision（Key 首次创建时的 revision）
    private final Map<String, Long> createRevisions = new HashMap<>();
    // Key → 关联的 leaseId
    private final Map<String, String> keyLeaseMap = new HashMap<>();
    // Key → version（key 从创建以来被修改的次数，etcd 语义，从 1 开始）
    private final Map<String, Long> keyVersions = new HashMap<>();

    private long currentRevision = 0;

    public synchronized KeyValue put(String key, String value, String leaseId) {
        currentRevision++;
        List<VersionedValue> versions = store.computeIfAbsent(key, k -> new ArrayList<>());
        versions.add(new VersionedValue(currentRevision, value, false));
        if (!createRevisions.containsKey(key)) {
            createRevisions.put(key, currentRevision);
        }
        keyVersions.merge(key, 1L, Long::sum);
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
        long ver = keyVersions.getOrDefault(key, 0L);
        keyVersions.remove(key);
        return new KeyValue(key, null, currentRevision,
            createRevisions.getOrDefault(key, 0L), currentRevision, null, ver);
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
        if (prefix.isEmpty()) {
            // 空前缀返回所有 key
            List<KeyValue> all = new ArrayList<>();
            for (Map.Entry<String, List<VersionedValue>> e : store.entrySet()) {
                VersionedValue latest = e.getValue().get(e.getValue().size() - 1);
                if (!latest.isDeleted()) {
                    all.add(buildKeyValue(e.getKey(), e.getValue(), keyLeaseMap.get(e.getKey())));
                }
            }
            return all;
        }
        // 找到最后一个不为 ￿ 的字符位置，执行进位
        int lastIdx = prefix.length() - 1;
        while (lastIdx >= 0 && prefix.charAt(lastIdx) == '￿') {
            lastIdx--;
        }
        if (lastIdx < 0) {
            // 所有字符都是 ￿，只能全扫描过滤
            List<KeyValue> result = new ArrayList<>();
            for (Map.Entry<String, List<VersionedValue>> e : store.entrySet()) {
                if (e.getKey().startsWith(prefix)) {
                    VersionedValue latest = e.getValue().get(e.getValue().size() - 1);
                    if (!latest.isDeleted()) {
                        result.add(buildKeyValue(e.getKey(), e.getValue(), keyLeaseMap.get(e.getKey())));
                    }
                }
            }
            return result;
        }
        String end = prefix.substring(0, lastIdx) + (char)(prefix.charAt(lastIdx) + 1);
        return getRange(prefix, end);
    }

    public synchronized long getCurrentRevision() { return currentRevision; }

    /** 供快照恢复时直接设置 revision，避免 Watch sinceRevision 失效 */
    public synchronized void setCurrentRevision(long revision) {
        this.currentRevision = revision;
    }

    /** 清空所有状态，用于 applySnapshot 前的重置 */
    public synchronized void reset() {
        store.clear();
        createRevisions.clear();
        keyLeaseMap.clear();
        keyVersions.clear();
        currentRevision = 0;
    }

    private KeyValue buildKeyValue(String key, List<VersionedValue> versions, String leaseId) {
        VersionedValue latest = versions.get(versions.size() - 1);
        long createRev = createRevisions.getOrDefault(key, latest.getRevision());
        long version = keyVersions.getOrDefault(key, 0L);
        return new KeyValue(key, latest.getValue(), currentRevision,
            createRev, latest.getRevision(), leaseId, version);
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
