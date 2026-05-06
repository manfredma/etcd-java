package com.github.etcdjava.raft;

import com.github.etcdjava.storage.LogEntry;

/**
 * Raft 状态机接口，定义应用层与 Raft 共识层之间的交互契约。
 *
 * <p>Raft 算法保证所有节点以相同顺序 apply 相同的日志条目，从而使各节点的状态机
 * 保持一致。状态机的具体语义（KV 存储、计数器等）由实现类定义，Raft 层对此不透明。
 *
 * <p>状态机的三个核心操作：
 * <ul>
 *   <li>{@link #apply}：将已提交的日志条目应用到状态机，改变其内部状态。</li>
 *   <li>{@link #takeSnapshot}：将当前状态序列化为字节数组，用于日志压缩。</li>
 *   <li>{@link #applySnapshot}：从快照字节数组恢复状态机，替代逐条重放日志。</li>
 * </ul>
 *
 * <p>对应真实 etcd：真实 etcd 的状态机是 {@code etcdserver.EtcdServer}，
 * 通过 {@code apply()} 方法处理已提交的 Raft 条目，底层使用 BoltDB 持久化 KV 状态。
 * 本实现的 {@link com.github.etcdjava.kvstore.KVStore} 是对应的简化实现。
 *
 * <p>线程模型：所有方法均由 Raft 事件循环线程（raft-event-loop）调用，
 * 实现类无需处理并发，但不得在这些方法中执行阻塞操作（如网络 I/O），
 * 否则会阻塞整个 Raft 事件循环。
 */
public interface StateMachine {

    /**
     * 将已提交的日志条目应用到状态机。
     *
     * <p>此方法在日志条目被 Raft 多数派确认（commitIndex 推进）后调用。
     * 调用方保证：
     * <ul>
     *   <li>条目按 index 升序、单调递增地调用，不会跳过任何 index</li>
     *   <li>同一条目不会被重复 apply（由 RaftLog.applied 跟踪）</li>
     *   <li>条目的 data 字段包含应用层命令的序列化字节</li>
     * </ul>
     *
     * <p>Raft 论文引用：§5.3 — 一旦日志条目被提交，Leader 通知所有 Follower，
     * 各节点将该条目应用到本地状态机。
     *
     * @param entry 已提交的日志条目，包含 index、term 和应用层命令字节
     */
    void apply(LogEntry entry);

    /**
     * 获取当前状态机的全量快照数据（序列化为字节数组）。
     *
     * <p>快照数据对 Raft 层不透明，由 {@link #applySnapshot} 负责解析。
     * 调用方（RaftNode）会将此数据存入 {@link com.github.etcdjava.storage.Snapshot}，
     * 并通过 InstallSnapshot RPC 发送给落后的 Follower。
     *
     * <p>此方法应返回调用时刻的状态机完整状态，不应包含未 apply 的条目。
     *
     * <p>Raft 论文引用：§7 — 快照包含当前状态机的完整状态，
     * 以及日志中最后一条被快照覆盖的条目的 index 和 term。
     *
     * @return 状态机序列化字节，不得为 null，可为空字节数组（表示空状态机）
     */
    byte[] takeSnapshot();

    /**
     * 用快照数据恢复状态机，替代逐条重放日志。
     *
     * <p>此方法在以下场景被调用：
     * <ul>
     *   <li>节点启动时，若存在已保存的快照</li>
     *   <li>Follower 收到 Leader 的 InstallSnapshot RPC 时</li>
     * </ul>
     * 调用此方法后，状态机应完全替换为快照中的状态，丢弃之前的所有状态。
     *
     * <p>Raft 论文引用：§7 — 收到快照后，Follower 用快照替换自己的状态机，
     * 并将 lastApplied 和 commitIndex 设置为 lastIncludedIndex。
     *
     * @param snapshotData {@link #takeSnapshot} 返回的序列化字节，不得为 null
     */
    void applySnapshot(byte[] snapshotData);
}
