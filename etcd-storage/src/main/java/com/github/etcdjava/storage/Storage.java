package com.github.etcdjava.storage;

import java.util.List;

/**
 * Raft 持久化存储层的核心接口，定义了日志条目、硬状态和快照的读写契约。
 *
 * <p>Raft 算法要求节点在响应 RPC 之前必须将特定状态持久化到稳定存储，以保证崩溃恢复后
 * 的正确性。本接口将这些持久化职责抽象为统一的 API，使 RaftNode 与具体存储介质解耦。
 * 实现类可以是文件系统（{@link FileStorage}）、内存（用于测试）或其他介质。
 *
 * <p>对应真实 etcd：真实 etcd 的存储层位于 {@code etcd/server/storage/wal}（WAL）和
 * {@code etcd/server/storage/backend}（BoltDB 后端）。本实现将两者合并为单一接口，
 * 使用 JSON 序列化的 WAL 文件替代 etcd 的 protobuf + BoltDB 方案，适合教学目的。
 *
 * <p>线程模型：所有方法均可被 Raft 事件循环线程（raft-event-loop）调用。
 * 实现类必须保证线程安全，通常通过 {@code synchronized} 或锁实现。
 */
public interface Storage {

    /**
     * 将日志条目追加到 WAL，同时更新内存缓存。
     *
     * <p>调用方保证 entries 中的 index 单调递增，且紧接 getLastIndex() 之后。
     * 实现类必须在方法返回前将数据刷写到磁盘（fsync 语义），确保崩溃后可恢复。
     *
     * <p>Raft 论文引用：§5.3 — Leader 在响应客户端之前必须将日志条目持久化。
     *
     * @param entries 待追加的日志条目列表，不得为 null 或包含 null 元素
     */
    void appendEntries(List<LogEntry> entries);

    /**
     * 查询 [fromIndex, toIndex) 范围内的日志条目（左闭右开区间）。
     *
     * <p>如果请求的范围超出当前日志（已被快照截断或尚未写入），
     * 实现类应返回范围内实际存在的条目子集，而不是抛出异常。
     *
     * @param fromIndex 起始 index（含）
     * @param toIndex   终止 index（不含）
     * @return 范围内的日志条目，可能为空列表
     */
    List<LogEntry> getEntries(long fromIndex, long toIndex);

    /**
     * 获取最后一条日志的 index。
     *
     * <p>若内存中无日志条目（全部被快照截断），则返回快照的 lastIncludedIndex。
     * 若既无日志也无快照，返回 0。
     *
     * @return 最后一条日志的 index，最小值为 0
     */
    long getLastIndex();

    /**
     * 获取指定 index 对应的日志 term。
     *
     * <p>当 index 等于快照的 lastIncludedIndex 时，返回快照的 lastIncludedTerm。
     * 当 index 既不在日志缓存中也不是快照边界时，抛出 {@link StorageException}。
     *
     * <p>Raft 论文引用：§5.3 — AppendEntries 一致性检查需要比对 prevLogTerm。
     *
     * @param index 要查询的日志 index
     * @return 对应的 term 值
     * @throws StorageException 当 index 对应的条目不存在时
     */
    long getTerm(long index);

    /**
     * 持久化 Raft 硬状态（HardState）。
     *
     * <p>硬状态包含 currentTerm、votedFor 和 commitIndex，这三个字段在崩溃恢复后
     * 必须保持准确，否则会违反 Raft 安全性（如重复投票、提交回滚等）。
     * 实现类必须在方法返回前完成磁盘写入。
     *
     * <p>Raft 论文引用：§5.2、§5.4 — currentTerm 和 votedFor 必须在响应 RPC 前持久化。
     *
     * @param state 要持久化的硬状态，不得为 null
     */
    void saveHardState(HardState state);

    /**
     * 加载已持久化的 Raft 硬状态。
     *
     * <p>首次启动（无持久化数据）时返回初始状态：term=0, votedFor=null, commitIndex=0。
     *
     * @return 已持久化的硬状态，永不返回 null
     */
    HardState loadHardState();

    /**
     * 保存状态机快照，并截断快照之前的 WAL 日志。
     *
     * <p>快照保存后，所有 index 小于等于 snapshot.meta.lastIncludedIndex 的日志条目
     * 均可从 WAL 中删除，以释放磁盘空间。实现类应保证快照写入的原子性，
     * 避免崩溃时出现元数据存在但数据缺失的不一致状态。
     *
     * <p>Raft 论文引用：§7 — 日志压缩（Log Compaction），快照是压缩的标准手段。
     *
     * @param snapshot 包含元数据和状态机序列化数据的快照对象，不得为 null
     */
    void saveSnapshot(Snapshot snapshot);

    /**
     * 加载最新的快照。
     *
     * <p>若无快照，返回 {@link Snapshot#isEmpty()} 为 true 的对象（lastIncludedIndex=0）。
     *
     * @return 最新快照，永不返回 null
     */
    Snapshot loadSnapshot();

    /**
     * 截断 index（含）及之后的所有日志条目，用于日志回滚。
     *
     * <p>当 Follower 收到 AppendEntries 发现日志冲突时，需要先截断冲突位置之后的条目，
     * 再追加 Leader 发来的新条目。截断操作必须同时更新内存缓存和磁盘 WAL。
     *
     * <p>Raft 论文引用：§5.3 — 如果现有条目与新条目冲突（相同 index 但 term 不同），
     * 删除现有条目及其之后的所有条目。
     *
     * @param index 截断起始位置（含），该 index 及之后的所有条目均被删除
     */
    void truncateFrom(long index);
}
