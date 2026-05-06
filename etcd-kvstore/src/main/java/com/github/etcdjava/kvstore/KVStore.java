package com.github.etcdjava.kvstore;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.etcdjava.raft.StateMachine;
import com.github.etcdjava.storage.LogEntry;

import java.io.IOException;
import java.util.*;

/**
 * etcd 风格的 KV 存储状态机，实现 {@link StateMachine} 接口，作为 Raft 共识层的应用层。
 *
 * <p>KVStore 是整个系统的核心业务逻辑层，负责：
 * <ul>
 *   <li>将 Raft 已提交的日志条目（{@link LogEntry}）反序列化为 {@link KVCommand}，
 *       并分发给对应的处理器（MVCC 存储、Lease 管理、事务处理）</li>
 *   <li>通过 {@link MVCCStore} 提供带版本历史的 KV 读写</li>
 *   <li>通过 {@link WatchManager} 提供键变更的 Long Polling 订阅</li>
 *   <li>通过 {@link LeaseManager} 提供 TTL 租约管理（键与租约绑定，租约过期则键自动删除）</li>
 *   <li>通过 {@link TxnProcessor} 提供原子事务（compare-and-swap 语义）</li>
 * </ul>
 *
 * <p>命令流程：客户端写请求 → HTTP 层 → KVStore.propose() → Raft 共识 → KVStore.apply() → MVCC/Lease/Txn
 * 这确保所有写操作经过 Raft 多数派确认后才对外可见，保证线性一致性。
 *
 * <p>对应真实 etcd：真实 etcd 的状态机是 {@code etcdserver.EtcdServer}，
 * 通过 {@code applyEntryNormal()} 处理已提交的 Raft 条目，底层使用 BoltDB 持久化 KV 状态。
 * 本实现使用内存 {@link MVCCStore}，不支持持久化 KV 数据（重启后通过快照恢复）。
 *
 * <p>线程模型：
 * <ul>
 *   <li>{@link #apply} 和 {@link #takeSnapshot}/{@link #applySnapshot}：由 Raft 事件循环线程调用</li>
 *   <li>查询方法（get/getRange/getByPrefix）：由 HTTP 处理线程调用，MVCCStore 内部 synchronized 保护</li>
 *   <li>LeaseManager 的过期检查：由独立的 lease-checker 线程执行</li>
 * </ul>
 */
public class KVStore implements StateMachine {

    /** MVCC KV 存储，提供带版本历史的键值操作 */
    private final MVCCStore mvccStore;
    /** Watch 订阅管理，提供键变更的 Long Polling 通知 */
    private final WatchManager watchManager;
    /** Lease 租约管理，提供 TTL 过期自动删除功能 */
    private final LeaseManager leaseManager;
    /** 事务处理器，提供 compare-and-swap 原子事务 */
    private final TxnProcessor txnProcessor;
    private final ObjectMapper mapper;

    /**
     * 创建 KVStore 实例，初始化所有子组件并启动 LeaseManager。
     *
     * <p>LeaseManager 在构造器中启动（{@code leaseManager.start()}），
     * 开始定期检查过期租约。若在 Spring 容器中使用，应通过 {@code @Bean(initMethod="start")}
     * 控制启动时机，此处的 start() 调用兼容非 Spring 使用场景（如单元测试）。
     */
    public KVStore() {
        this.mvccStore = new MVCCStore();
        this.watchManager = new WatchManager();
        // onLeaseKeyExpired 回调：当租约过期时，通知 KVStore 删除关联的 key
        this.leaseManager = new LeaseManager(this::onLeaseKeyExpired);
        this.txnProcessor = new TxnProcessor(mvccStore);
        this.mapper = new ObjectMapper();
        // leaseManager 由 Spring @Bean(initMethod="start") 负责启动，
        // 此处仅保留以兼容非 Spring 使用场景（单元测试）
        leaseManager.start();
    }

    /**
     * 停止 KVStore，关闭 LeaseManager 的后台线程。
     *
     * <p>应在节点停止时调用，避免 JVM 无法退出。
     */
    public void stop() {
        leaseManager.stop();
    }

    /**
     * 将已提交的 Raft 日志条目应用到 KV 状态机。
     *
     * <p>此方法是 Raft 状态机的核心入口，将 {@link LogEntry#getData()} 反序列化为
     * {@link KVCommand}，并根据命令类型分发给对应的处理器：
     * <ul>
     *   <li>PUT：写入 KV 对，触发 Watch 通知</li>
     *   <li>DELETE：删除 KV 对（逻辑删除，写入 tombstone），触发 Watch 通知</li>
     *   <li>TXN：原子事务（compare-and-swap）</li>
     *   <li>LEASE_GRANT：创建新租约</li>
     *   <li>LEASE_REVOKE：撤销租约，删除关联的所有 key</li>
     *   <li>LEASE_KEEPALIVE：续租，重置 TTL 计时器</li>
     * </ul>
     *
     * <p>Raft 保证此方法在所有节点上以相同顺序调用，因此状态机状态在所有节点上保持一致。
     *
     * @param entry 已提交的 Raft 日志条目，data 字段包含 KVCommand 的 JSON 序列化字节
     * @throws RuntimeException 反序列化失败时抛出（通常是 JSON 格式错误）
     */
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
                    // 撤销租约：先获取关联的 key 列表，再逐一删除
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

    /**
     * 应用 PUT 命令：写入 KV 对，绑定租约（若有），并触发 Watch 通知。
     *
     * <p>执行步骤：
     * <ol>
     *   <li>记录 PUT 前的旧值（用于 Watch 事件的 prevKv 字段）</li>
     *   <li>调用 MVCCStore.put() 写入新值，获取包含新 revision 的 KeyValue</li>
     *   <li>若命令携带 leaseId，将 key 绑定到对应租约（租约过期时自动删除此 key）</li>
     *   <li>通知 WatchManager 此 key 发生了 PUT 事件</li>
     * </ol>
     *
     * @param cmd PUT 命令，包含 key、value 和可选的 leaseId
     */
    private void applyPut(KVCommand cmd) {
        KeyValue prev = mvccStore.get(cmd.getKey());  // 记录旧值，用于 Watch 事件
        KeyValue kv = mvccStore.put(cmd.getKey(), cmd.getValue(), cmd.getLeaseId());
        if (cmd.getLeaseId() != null) {
            // 将 key 绑定到租约：租约过期时，此 key 会被自动删除
            leaseManager.attachKey(cmd.getLeaseId(), cmd.getKey());
        }
        // 通知 Watch 订阅者：此 key 发生了 PUT 事件
        WatchEvent event = new WatchEvent(WatchEventType.PUT, kv, prev);
        watchManager.notify(cmd.getKey(), event);
    }

    /**
     * 应用 DELETE 命令：逻辑删除 KV 对（写入 tombstone），并触发 Watch 通知。
     *
     * <p>逻辑删除：MVCCStore 不会立即移除版本链，而是追加一条 isDeleted=true 的
     * VersionedValue（tombstone），保留历史版本信息。
     * 若 key 不存在（已删除或从未存在），则不触发 Watch 通知（静默忽略）。
     *
     * @param key 要删除的 key
     */
    private void applyDelete(String key) {
        KeyValue prev = mvccStore.get(key);  // 记录删除前的旧值
        KeyValue deleted = mvccStore.delete(key);
        if (deleted != null) {
            // key 确实存在且被删除：构造 DELETE 事件并通知 Watch 订阅者
            // DELETE 事件的 kv 字段：value 为 null，revision 为删除时的 revision
            WatchEvent event = new WatchEvent(WatchEventType.DELETE,
                new KeyValue(key, null, deleted.getRevision(),
                    deleted.getCreateRevision(), deleted.getModRevision(), null, 0L),
                prev);
            watchManager.notify(key, event);
        }
    }

    /**
     * 租约过期回调：当 LeaseManager 检测到租约过期时，通过此回调删除关联的 key。
     *
     * <p>此回调在 lease-checker 线程中调用，直接调用 applyDelete() 修改 MVCCStore 状态。
     * 注意：这是一个不经过 Raft 共识的直接状态修改，在多节点部署中可能导致不一致。
     * 生产级实现应将租约过期事件通过 Raft propose 传播，保证所有节点一致删除。
     *
     * @param key 租约过期导致需要删除的 key
     */
    private void onLeaseKeyExpired(String key) {
        applyDelete(key);
    }

    /**
     * 获取当前状态机的全量快照数据（序列化为 JSON 字节数组）。
     *
     * <p>快照内容：
     * <ul>
     *   <li>{@code kvs}：所有当前有效（未删除）的 KV 对（Map&lt;String, String&gt;）</li>
     *   <li>{@code revision}：当前全局 revision，确保快照恢复后 Watch sinceRevision 语义正确</li>
     * </ul>
     * 注意：快照仅包含当前有效的 KV 对，不包含历史版本（tombstone），
     * 恢复后 MVCC 历史版本链将丢失，但当前状态完整。
     *
     * @return 包含 kvs 和 revision 的 JSON 字节数组
     */
    @Override
    public byte[] takeSnapshot() {
        try {
            Map<String, Object> state = new HashMap<>();
            state.put("kvs", mvccStore.getAllCurrentKV());        // 当前有效 KV 对
            state.put("revision", mvccStore.getCurrentRevision()); // 当前 revision
            return mapper.writeValueAsBytes(state);
        } catch (IOException e) {
            throw new RuntimeException("Failed to take snapshot", e);
        }
    }

    /**
     * 从快照字节数组恢复状态机，替换当前全部状态。
     *
     * <p>恢复步骤：
     * <ol>
     *   <li>调用 MVCCStore.reset() 清空所有现有状态（避免已删除的 key 残留）</li>
     *   <li>逐一写入快照中的 KV 对（使用 put() 重建版本链）</li>
     *   <li>恢复 revision 到快照时的值（确保 Watch sinceRevision 语义正确）</li>
     * </ol>
     *
     * <p>注意：恢复后 MVCC 历史版本链仅包含快照时的当前值（每个 key 只有一个版本），
     * 历史版本信息（tombstone、旧版本）将丢失。
     *
     * @param snapshotData {@link #takeSnapshot} 返回的 JSON 字节数组
     */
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
            // 若快照 revision > 当前 revision，则更新（防止 put() 重建时 revision 从 0 开始）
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

    // ---- 供 HTTP 层调用的查询方法（读操作，不经过 Raft，直接读本地状态）----

    /**
     * 查询单个 key 的当前值。
     *
     * <p>直接读取本地 MVCCStore，不经过 Raft。在强一致性要求下，
     * 应使用 ReadIndex 机制确保读到最新提交的值（本实现未实现 ReadIndex）。
     *
     * @param key 要查询的 key
     * @return 当前值，若 key 不存在或已删除则返回 null
     */
    public KeyValue get(String key) {
        return mvccStore.get(key);
    }

    /**
     * 查询 [start, end) 范围内的所有当前有效 KV 对。
     *
     * @param start 起始 key（含）
     * @param end   终止 key（不含）
     * @return 范围内的 KV 对列表，按 key 字典序排列
     */
    public List<KeyValue> getRange(String start, String end) {
        return mvccStore.getRange(start, end);
    }

    /**
     * 查询指定前缀的所有当前有效 KV 对。
     *
     * @param prefix key 前缀，空字符串表示查询所有 key
     * @return 匹配前缀的 KV 对列表，按 key 字典序排列
     */
    public List<KeyValue> getByPrefix(String prefix) {
        return mvccStore.getByPrefix(prefix);
    }

    /**
     * 获取当前全局 revision。
     *
     * <p>revision 是单调递增的全局计数器，每次 PUT 或 DELETE 操作都会递增。
     * 客户端可以使用 revision 实现 Watch sinceRevision 语义。
     *
     * @return 当前 revision，初始值为 0
     */
    public long getCurrentRevision() {
        return mvccStore.getCurrentRevision();
    }

    /** 获取 WatchManager，供 HTTP 层注册 Watch 订阅 */
    public WatchManager getWatchManager() {
        return watchManager;
    }

    /** 获取 LeaseManager，供 HTTP 层查询租约信息 */
    public LeaseManager getLeaseManager() {
        return leaseManager;
    }

    /**
     * 处理事务请求（直接调用，不经过 Raft）。
     *
     * <p>注意：此方法直接修改 MVCCStore 状态，不经过 Raft 共识。
     * 在多节点部署中，事务应通过 propose(TXN 命令) 传播，保证所有节点一致执行。
     * 此方法用于单节点场景或 Raft apply() 内部调用。
     *
     * @param req 事务请求（compare + success/failure 操作列表）
     * @return true 表示 compare 条件满足，success 路径执行；false 表示 failure 路径执行
     */
    public boolean processTxn(TxnRequest req) {
        return txnProcessor.process(req);
    }
}
