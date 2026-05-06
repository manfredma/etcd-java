package com.github.etcdjava.kvstore;

import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;

/**
 * Lease（租约）管理器，提供 TTL（Time-To-Live）过期自动删除功能。
 *
 * <p>Lease 是 etcd 的核心特性之一，允许客户端将 key 绑定到一个有 TTL 的租约。
 * 租约过期时，所有绑定到该租约的 key 会被自动删除。
 * 客户端可以通过 KeepAlive 心跳续租，防止租约意外过期。
 *
 * <p>典型使用场景：
 * <ul>
 *   <li>服务注册：服务启动时创建租约并注册服务信息，定期续租；
 *       服务崩溃后租约过期，注册信息自动删除</li>
 *   <li>分布式锁：持有锁的节点定期续租，崩溃后锁自动释放</li>
 *   <li>临时配置：创建有 TTL 的配置项，自动过期</li>
 * </ul>
 *
 * <p>实现机制：
 * <ul>
 *   <li>每个租约对应一个 {@link LeaseInfo}，记录 TTL 和过期时间</li>
 *   <li>后台线程（lease-checker）每 500ms 检查一次过期租约</li>
 *   <li>发现过期租约时，撤销租约并通过 {@code onKeyExpired} 回调通知 KVStore 删除关联 key</li>
 * </ul>
 *
 * <p>注意：本实现的租约过期是通过后台线程直接删除 key，不经过 Raft 共识。
 * 在多节点部署中，这可能导致不同节点在不同时间删除 key，破坏一致性。
 * 生产级实现应将租约过期事件通过 Raft propose 传播（真实 etcd 的做法）。
 *
 * <p>对应真实 etcd：真实 etcd 的 Lease 实现位于 {@code etcd/server/lease} 包，
 * 通过 Raft 共识传播租约过期事件，保证所有节点一致删除。本实现是简化版。
 *
 * <p>线程模型：
 * <ul>
 *   <li>{@link #grant}/{@link #revoke}/{@link #keepAlive}/{@link #attachKey}：
 *       由 Raft 事件循环线程（KVStore.apply()）调用，ConcurrentHashMap 保证线程安全</li>
 *   <li>{@link #checkExpiredLeases}：由 lease-checker 后台线程每 500ms 调用一次</li>
 *   <li>{@code onKeyExpired} 回调：在 lease-checker 线程中执行，直接修改 MVCCStore</li>
 * </ul>
 */
public class LeaseManager {

    /**
     * 活跃租约映射：leaseId → LeaseInfo。
     * 使用 ConcurrentHashMap 保证 lease-checker 线程和 Raft 事件循环线程的并发安全。
     */
    private final Map<String, LeaseInfo> leases = new ConcurrentHashMap<>();
    /**
     * 租约 key 过期回调，当租约过期时通知 KVStore 删除关联的 key。
     * 参数为过期的 key 字符串。
     */
    private final Consumer<String> onKeyExpired;  // 回调：通知 MVCCStore 删除 key

    /**
     * Leader 判断回调：只有 Leader 节点才应触发租约过期删除，保证多节点一致性。
     * 返回 true 表示本节点是 Leader，可以执行过期检查；返回 false 则跳过本轮检查。
     *
     * <p>真实 etcd 的做法：Leader 检测到租约过期后，通过 Raft propose 一条 LEASE_REVOKE
     * 命令，所有节点通过 apply 日志来统一删除。本实现简化为 Leader 直接触发本地删除。
     */
    private java.util.function.BooleanSupplier isLeader = () -> true;

    /** lease-checker 后台线程的调度器 */
    private ScheduledExecutorService scheduler;

    /**
     * 创建 LeaseManager 实例。
     *
     * @param onKeyExpired 租约 key 过期回调，参数为过期的 key 字符串
     */
    public LeaseManager(Consumer<String> onKeyExpired) {
        this.onKeyExpired = onKeyExpired;
    }

    /**
     * 设置 Leader 判断回调，由外部（KVStore/EtcdConfig）注入 RaftNode 的状态查询。
     *
     * <p>只有 Leader 应该触发租约过期删除，防止多个节点同时删除 key 导致 Watch
     * 事件重复触发（虽然最终一致，但会产生重复事件）。
     *
     * @param isLeader 返回 true 表示本节点当前是 Leader
     */
    public void setIsLeader(java.util.function.BooleanSupplier isLeader) {
        this.isLeader = isLeader;
    }

    /**
     * 启动 lease-checker 后台线程，开始定期检查过期租约。
     *
     * <p>检查间隔为 500ms（初始延迟 500ms），精度约为 500ms（租约可能在 TTL 后最多
     * 500ms 才被检测到过期）。
     * 后台线程设为守护线程（daemon），JVM 退出时自动终止。
     */
    public void start() {
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "lease-checker");
            t.setDaemon(true);  // 守护线程，JVM 退出时自动终止
            return t;
        });
        // 每 500ms 检查一次过期租约（初始延迟 500ms）
        scheduler.scheduleAtFixedRate(this::checkExpiredLeases, 500, 500, TimeUnit.MILLISECONDS);
    }

    /**
     * 停止 lease-checker 后台线程，立即中断所有待执行的检查任务。
     *
     * <p>应在节点停止时调用，避免 JVM 无法退出。
     */
    public void stop() {
        if (scheduler != null) {
            scheduler.shutdownNow();
        }
    }

    /**
     * 创建一个新租约。
     *
     * <p>租约创建后立即开始计时，{@code ttlSeconds} 秒后过期（若未续租）。
     * 若 leaseId 已存在，则覆盖旧租约（包括旧租约绑定的 key）。
     *
     * @param leaseId    租约的唯一标识符（由客户端生成或服务端分配）
     * @param ttlSeconds 租约的 TTL（秒），必须大于 0
     */
    public void grant(String leaseId, long ttlSeconds) {
        leases.put(leaseId, new LeaseInfo(leaseId, ttlSeconds));
    }

    /**
     * 将一个 key 绑定到指定租约。
     *
     * <p>绑定后，当租约过期或被撤销时，此 key 会被自动删除。
     * 若 leaseId 不存在（租约已过期或未创建），此方法静默忽略。
     *
     * @param leaseId 租约 ID
     * @param key     要绑定的 key
     */
    public void attachKey(String leaseId, String key) {
        LeaseInfo info = leases.get(leaseId);
        if (info != null) {
            info.getKeys().add(key);
        }
    }

    /**
     * 将一个 key 从指定租约解绑。
     *
     * <p>解绑后，即使租约过期，此 key 也不会被自动删除。
     * 若 leaseId 不存在，此方法静默忽略。
     *
     * @param leaseId 租约 ID
     * @param key     要解绑的 key
     */
    public void detachKey(String leaseId, String key) {
        LeaseInfo info = leases.get(leaseId);
        if (info != null) {
            info.getKeys().remove(key);
        }
    }

    /**
     * 撤销指定租约，返回该租约绑定的所有 key。
     *
     * <p>撤销后，调用方负责删除返回的 key（通常是 KVStore.apply() 中的 LEASE_REVOKE 命令）。
     * 若 leaseId 不存在，返回空列表。
     *
     * @param leaseId 要撤销的租约 ID
     * @return 该租约绑定的所有 key 列表（调用方需要删除这些 key）
     */
    public List<String> revoke(String leaseId) {
        LeaseInfo info = leases.remove(leaseId);
        if (info == null) {
            return Collections.emptyList();
        }
        return new ArrayList<>(info.getKeys());
    }

    /**
     * 续租（KeepAlive），重置租约的过期时间。
     *
     * <p>客户端应在租约过期前定期调用此方法（通常在 TTL/3 时发送 KeepAlive）。
     * 若 leaseId 不存在（租约已过期），此方法静默忽略。
     *
     * <p>对应真实 etcd：真实 etcd 的 KeepAlive 通过 gRPC 流式 RPC 实现，
     * 客户端持续发送心跳，服务端更新租约的过期时间。
     *
     * @param leaseId 要续租的租约 ID
     */
    public void keepAlive(String leaseId) {
        LeaseInfo info = leases.get(leaseId);
        if (info != null) info.keepAlive();  // 重置过期时间 = 当前时间 + TTL
    }

    /**
     * 查询指定租约的信息。
     *
     * @param leaseId 租约 ID
     * @return 租约信息（包含 TTL、过期时间、绑定的 key 列表），若不存在则返回 null
     */
    public LeaseInfo get(String leaseId) {
        return leases.get(leaseId);
    }

    /**
     * 检查并处理所有过期的租约（由 lease-checker 后台线程定期调用）。
     *
     * <p>检查逻辑：
     * <ol>
     *   <li>遍历所有活跃租约，收集已过期的 leaseId</li>
     *   <li>对每个过期租约调用 revoke() 获取绑定的 key 列表</li>
     *   <li>对每个 key 调用 onKeyExpired 回调（通知 KVStore 删除 key）</li>
     * </ol>
     *
     * <p>注意：此方法在 lease-checker 线程中执行，onKeyExpired 回调直接修改 MVCCStore。
     * 在生产级实现中，应通过 Raft propose 传播过期事件，保证多节点一致性。
     */
    private void checkExpiredLeases() {
        // 只有 Leader 节点才触发租约过期删除，防止 Follower 与 Leader 同时删除造成重复事件
        // 注意：本实现仍是直接删除而非通过 Raft propose，多节点场景下仍有一致性差距
        if (!isLeader.getAsBoolean()) {
            return;
        }
        List<String> expiredIds = new ArrayList<>();
        // 第一步：收集所有过期的 leaseId（不在 ConcurrentHashMap 迭代时修改）
        for (Map.Entry<String, LeaseInfo> entry : leases.entrySet()) {
            if (entry.getValue().isExpired()) {
                expiredIds.add(entry.getKey());
            }
        }
        // 第二步：撤销过期租约并通知 KVStore 删除关联的 key
        for (String leaseId : expiredIds) {
            List<String> keys = revoke(leaseId);
            for (String key : keys) {
                onKeyExpired.accept(key);  // 通知 KVStore 删除此 key
            }
        }
    }

    /**
     * 获取所有活跃租约的只读视图（供 HTTP 层查询租约列表使用）。
     *
     * @return 所有活跃租约的不可修改映射（leaseId → LeaseInfo）
     */
    public Map<String, LeaseInfo> getAll() {
        return Collections.unmodifiableMap(leases);
    }
}
