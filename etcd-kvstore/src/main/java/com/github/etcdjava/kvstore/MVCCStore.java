package com.github.etcdjava.kvstore;

import java.util.*;

/**
 * 多版本并发控制（MVCC）KV 存储，维护每个 key 的完整版本历史。
 *
 * <p>MVCC（Multi-Version Concurrency Control）是 etcd 的核心存储机制。
 * 每次写操作（PUT/DELETE）都会递增全局 revision 并追加一个新版本，
 * 而不是覆盖旧值，从而保留完整的历史记录。这使得：
 * <ul>
 *   <li>Watch 订阅可以通过 sinceRevision 获取特定时间点之后的变更</li>
 *   <li>事务可以基于 createRevision 或 modRevision 进行条件检查</li>
 *   <li>客户端可以检测到并发修改（通过 modRevision 实现乐观锁）</li>
 * </ul>
 *
 * <p>数据结构：
 * <ul>
 *   <li>{@code store}：TreeMap&lt;key, List&lt;VersionedValue&gt;&gt;，
 *       每个 key 对应一个按 revision 升序排列的版本链</li>
 *   <li>{@code createRevisions}：记录每个 key 首次创建时的 revision（createRevision）</li>
 *   <li>{@code keyLeaseMap}：记录每个 key 绑定的 leaseId</li>
 *   <li>{@code keyVersions}：记录每个 key 从创建以来被修改的次数（version，从 1 开始）</li>
 *   <li>{@code currentRevision}：全局单调递增的 revision 计数器</li>
 * </ul>
 *
 * <p>对应真实 etcd：真实 etcd 的 MVCC 存储位于 {@code etcd/server/storage/mvcc} 包，
 * 使用 BoltDB 作为后端存储，支持 Watch 历史记录和 Compaction（清理旧版本）。
 * 本实现使用纯内存 TreeMap，不支持 Compaction，适合教学目的。
 *
 * <p>线程模型：所有公共方法均通过 {@code synchronized} 保证线程安全。
 * 读操作（get/getRange/getByPrefix）和写操作（put/delete）在同一锁下执行，
 * 保证读写一致性。
 */
public class MVCCStore {

    /**
     * 主存储：key → 版本链（按 revision 升序排列）。
     * 使用 TreeMap 保证 key 字典序，支持高效的范围查询（subMap）。
     * 版本链中最后一个元素是当前最新版本；若 isDeleted=true，则表示该 key 已被逻辑删除。
     */
    private final TreeMap<String, List<VersionedValue>> store = new TreeMap<>();
    /**
     * key → createRevision（key 首次创建时的 revision）。
     * 即使 key 被删除后重新创建，createRevision 也会重置为新的 revision。
     * 用于事务的 CREATE_REVISION 条件检查（乐观锁）。
     */
    private final Map<String, Long> createRevisions = new HashMap<>();
    /**
     * key → leaseId（key 绑定的租约 ID）。
     * 租约过期时，LeaseManager 通过此映射找到需要删除的 key。
     * DELETE 操作后移除对应条目。
     */
    private final Map<String, String> keyLeaseMap = new HashMap<>();
    /**
     * key → version（key 从创建以来被修改的次数，etcd 语义，从 1 开始）。
     * 每次 PUT 操作 version 加一，DELETE 后 version 被移除（重新创建时从 1 开始）。
     * 用于事务的 VERSION 条件检查。
     */
    private final Map<String, Long> keyVersions = new HashMap<>();

    /**
     * 全局 revision 计数器，单调递增。
     * 每次 PUT 或 DELETE 操作都会递增，是 MVCC 版本控制的核心。
     * 初始值为 0，第一次写操作后变为 1。
     */
    private long currentRevision = 0;

    /**
     * 写入或更新一个 KV 对，递增全局 revision 并追加新版本到版本链。
     *
     * <p>MVCC 写入语义：
     * <ol>
     *   <li>全局 revision 递增（每次写操作唯一的版本号）</li>
     *   <li>向版本链追加新的 VersionedValue（isDeleted=false）</li>
     *   <li>若 key 首次创建，记录 createRevision</li>
     *   <li>更新 keyVersions（修改次数加一）</li>
     *   <li>更新 keyLeaseMap（绑定或清除租约）</li>
     * </ol>
     *
     * <p>对应真实 etcd：真实 etcd 的 put 操作在 BoltDB 中写入一条 key+revision 复合键的记录，
     * 并更新 key 的最新 revision 索引。本实现使用内存 List 模拟版本链。
     *
     * @param key     要写入的 key
     * @param value   要写入的 value
     * @param leaseId 关联的租约 ID，null 表示不绑定租约（同时清除已有租约绑定）
     * @return 写入后的 KeyValue 对象，包含新的 revision、createRevision、version 等字段
     */
    public synchronized KeyValue put(String key, String value, String leaseId) {
        currentRevision++;  // 递增全局 revision，每次写操作唯一的版本号
        List<VersionedValue> versions = store.computeIfAbsent(key, k -> new ArrayList<>());
        // 追加新版本到版本链（不覆盖旧版本，保留历史）
        versions.add(new VersionedValue(currentRevision, value, false));
        if (!createRevisions.containsKey(key)) {
            // 首次创建此 key：记录 createRevision
            createRevisions.put(key, currentRevision);
        }
        // 修改次数加一（etcd 的 version 字段，从 1 开始）
        keyVersions.merge(key, 1L, Long::sum);
        if (leaseId != null) {
            keyLeaseMap.put(key, leaseId);  // 绑定租约
        } else {
            keyLeaseMap.remove(key);  // 清除已有租约绑定（覆盖写时不绑定租约）
        }
        return buildKeyValue(key, versions, leaseId);
    }

    /**
     * 逻辑删除一个 KV 对，写入 tombstone（isDeleted=true 的版本）。
     *
     * <p>MVCC 删除语义（tombstone 机制）：
     * <ol>
     *   <li>若 key 不存在或已被删除（最新版本 isDeleted=true），静默返回 null</li>
     *   <li>全局 revision 递增</li>
     *   <li>向版本链追加一条 isDeleted=true 的 VersionedValue（tombstone）</li>
     *   <li>清除 keyLeaseMap 和 keyVersions 中的条目</li>
     * </ol>
     *
     * <p>tombstone 的作用：Watch 订阅者通过 sinceRevision 查询时，
     * 可以检测到 key 的删除事件（tombstone 的 revision > sinceRevision）。
     * 旧版本数据保留在版本链中，支持历史版本查询（本实现暂未对外暴露此功能）。
     *
     * <p>对应真实 etcd：真实 etcd 的删除操作在 BoltDB 中写入一条 isDeleted=true 的记录，
     * 并通过 Compaction 定期清理过期的 tombstone。
     *
     * @param key 要删除的 key
     * @return 删除前的 KeyValue（包含删除时的 revision），若 key 不存在则返回 null
     */
    public synchronized KeyValue delete(String key) {
        List<VersionedValue> versions = store.get(key);
        if (versions == null || versions.isEmpty()) {
            return null;
        }
        VersionedValue latest = versions.get(versions.size() - 1);
        if (latest.isDeleted()) {
            return null;  // 已经是逻辑删除状态，幂等返回
        }
        currentRevision++;  // 递增 revision，删除操作也产生新版本
        // 追加 tombstone：isDeleted=true，value=null
        versions.add(new VersionedValue(currentRevision, null, true));
        keyLeaseMap.remove(key);  // 清除租约绑定
        long ver = keyVersions.getOrDefault(key, 0L);
        keyVersions.remove(key);  // 清除修改计数（重新创建时从 1 开始）
        // 返回删除时的 KeyValue，包含 createRevision 和删除前的 version
        return new KeyValue(key, null, currentRevision,
            createRevisions.getOrDefault(key, 0L), currentRevision, null, ver);
    }

    /**
     * 获取指定 key 的当前值。
     *
     * <p>读取版本链中最新的 VersionedValue，若为 tombstone（isDeleted=true）则返回 null。
     *
     * @param key 要查询的 key
     * @return 当前 KeyValue，若 key 不存在或已删除则返回 null
     */
    public synchronized KeyValue get(String key) {
        List<VersionedValue> versions = store.get(key);
        if (versions == null || versions.isEmpty()) {
            return null;
        }
        VersionedValue latest = versions.get(versions.size() - 1);
        if (latest.isDeleted()) {
            return null;  // tombstone：key 已被逻辑删除
        }
        return buildKeyValue(key, versions, keyLeaseMap.get(key));
    }

    /**
     * 查询 [rangeStart, rangeEnd) 范围内的所有当前有效 KV 对（左闭右开区间）。
     *
     * <p>利用 TreeMap.subMap() 高效实现范围查询，时间复杂度 O(log n + k)，
     * 其中 n 为总 key 数，k 为结果集大小。
     * 过滤掉已逻辑删除（tombstone）的 key。
     *
     * @param rangeStart 起始 key（含）
     * @param rangeEnd   终止 key（不含）
     * @return 范围内的有效 KV 对列表，按 key 字典序排列
     */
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

    /**
     * 查询指定前缀的所有当前有效 KV 对。
     *
     * <p>前缀查询算法（Unicode 进位）：
     * <ol>
     *   <li>空前缀：返回所有有效 key（全扫描）</li>
     *   <li>非空前缀：将前缀的最后一个非 ￿（U+FFFF）字符加一，得到上界 end，
     *       然后调用 getRange(prefix, end) 进行范围查询</li>
     *   <li>若前缀全为 ￿（U+FFFF，Unicode 最大字符）：无法进位，退化为全扫描过滤</li>
     * </ol>
     *
     * <p>Unicode 进位算法示例：
     * <ul>
     *   <li>前缀 "/foo" → end = "/fop"（'o' + 1 = 'p'），查询 ["/foo", "/fop")</li>
     *   <li>前缀 "/foo￿" → 最后一个非 ￿ 字符是 'o'，end = "/fop"</li>
     *   <li>前缀 "￿￿￿" → 全为 ￿，退化为全扫描</li>
     * </ul>
     *
     * <p>此算法等价于真实 etcd 的 prefix 查询实现（{@code clientv3.WithPrefix()}），
     * 利用 TreeMap 的有序性将前缀匹配转化为范围查询，避免全表扫描。
     *
     * @param prefix key 前缀，空字符串表示查询所有 key
     * @return 匹配前缀的有效 KV 对列表，按 key 字典序排列
     */
    public synchronized List<KeyValue> getByPrefix(String prefix) {
        if (prefix.isEmpty()) {
            // 空前缀：返回所有有效 key（全扫描）
            List<KeyValue> all = new ArrayList<>();
            for (Map.Entry<String, List<VersionedValue>> e : store.entrySet()) {
                VersionedValue latest = e.getValue().get(e.getValue().size() - 1);
                if (!latest.isDeleted()) {
                    all.add(buildKeyValue(e.getKey(), e.getValue(), keyLeaseMap.get(e.getKey())));
                }
            }
            return all;
        }
        // Unicode 进位：找到最后一个不为 ￿（U+FFFF）的字符位置
        int lastIdx = prefix.length() - 1;
        while (lastIdx >= 0 && prefix.charAt(lastIdx) == '￿') {
            lastIdx--;
        }
        if (lastIdx < 0) {
            // 所有字符都是 ￿（U+FFFF），无法进位，退化为全扫描过滤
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
        // 将 lastIdx 处的字符加一（进位），构造上界 end
        // 例如：prefix="/foo" → end="/fop"，查询 ["/foo", "/fop") 即为所有 "/foo" 前缀的 key
        String end = prefix.substring(0, lastIdx) + (char)(prefix.charAt(lastIdx) + 1);
        return getRange(prefix, end);
    }

    /** 获取当前全局 revision（每次 PUT/DELETE 操作后递增） */
    public synchronized long getCurrentRevision() { return currentRevision; }

    /**
     * 直接设置全局 revision，供快照恢复时使用。
     *
     * <p>快照恢复时，通过 put() 重建 KV 对会从 0 开始递增 revision，
     * 导致恢复后的 revision 小于快照时的值，使 Watch sinceRevision 失效。
     * 此方法允许在重建完成后将 revision 直接设置为快照时的值。
     *
     * @param revision 要设置的 revision 值（通常为快照中保存的 revision）
     */
    public synchronized void setCurrentRevision(long revision) {
        this.currentRevision = revision;
    }

    /**
     * 清空所有状态，用于 applySnapshot() 前的重置。
     *
     * <p>清空所有内存数据结构，确保快照恢复时不会有旧数据残留。
     * 特别是已删除的 key（tombstone）不会出现在快照中，
     * 若不清空，重启后这些 key 的旧版本可能仍在内存中。
     */
    public synchronized void reset() {
        store.clear();
        createRevisions.clear();
        keyLeaseMap.clear();
        keyVersions.clear();
        currentRevision = 0;
    }

    /**
     * 构建 KeyValue 对象（内部辅助方法）。
     *
     * <p>从版本链中提取最新版本的字段，组装为完整的 KeyValue 对象。
     * KeyValue 包含 etcd 风格的元数据：revision（全局）、createRevision、modRevision、version。
     *
     * @param key      key 字符串
     * @param versions 版本链（非空，最后一个元素为最新版本）
     * @param leaseId  关联的租约 ID（可为 null）
     * @return 完整的 KeyValue 对象
     */
    private KeyValue buildKeyValue(String key, List<VersionedValue> versions, String leaseId) {
        VersionedValue latest = versions.get(versions.size() - 1);
        long createRev = createRevisions.getOrDefault(key, latest.getRevision());
        long version = keyVersions.getOrDefault(key, 0L);
        // currentRevision：全局当前 revision（响应时的快照 revision）
        // createRev：此 key 首次创建时的 revision
        // latest.getRevision()：此 key 最后一次修改时的 revision（modRevision）
        return new KeyValue(key, latest.getValue(), currentRevision,
            createRev, latest.getRevision(), leaseId, version);
    }

    /**
     * 获取所有当前有效的 KV 对（用于快照序列化）。
     *
     * <p>遍历所有 key，过滤掉已逻辑删除的 key，返回 key → value 的映射。
     * 此方法仅用于 {@link KVStore#takeSnapshot()}，不对外暴露历史版本。
     *
     * @return 所有有效 KV 对的 TreeMap（按 key 字典序排列，保证快照序列化的确定性）
     */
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
