package com.github.etcdjava.storage;

/**
 * Raft 硬状态（Hard State），包含节点崩溃恢复后必须准确还原的三个持久化字段。
 *
 * <p>Raft 将节点状态分为"硬状态"和"软状态"两类。硬状态必须在响应任何 RPC 之前写入
 * 稳定存储，因为这些字段的丢失或错误会直接破坏 Raft 的安全性保证：
 * <ul>
 *   <li>{@code currentTerm}：当前任期号。丢失会导致节点以过期 term 参与投票，
 *       可能选出多个 Leader（违反选举安全性）。</li>
 *   <li>{@code votedFor}：本任期内投票的 Candidate ID。丢失会导致节点在同一 term
 *       内重复投票，破坏"每个 term 最多一个 Leader"的保证。</li>
 *   <li>{@code commitIndex}：已提交的最高日志 index。持久化 commitIndex 可加速
 *       重启后的状态机恢复，避免重放所有日志。</li>
 * </ul>
 *
 * <p>对应真实 etcd：真实 etcd 使用 protobuf 定义的 {@code raftpb.HardState}（位于
 * {@code etcd/api/raftpb/raft.proto}），字段完全对应。commitIndex 在 etcd 中称为
 * {@code commit}。本实现在 WAL 中以 JSON 格式持久化，语义相同。
 *
 * <p>线程模型：HardState 是值对象，由 RaftNode 的事件循环线程创建并传递给 Storage，
 * 不应在多线程间共享同一实例并修改。
 */
public class HardState {
    /**
     * 节点见过的最大任期号。
     * 节点在收到更高 term 的消息时必须立即更新并持久化，然后转为 Follower。
     */
    private long currentTerm;
    /**
     * 本任期内投票给的 Candidate 节点 ID，未投票时为 null。
     * 每个 term 内最多投一票，此字段持久化保证节点重启后不会重复投票。
     */
    private String votedFor;  // 投票给的节点 ID，未投票时为 null
    /**
     * 已提交的最高日志 index（commitIndex）。
     * 持久化此字段使节点重启后可以跳过已提交日志的重新确认，直接从此处开始 apply。
     */
    private long commitIndex;

    /** Jackson 反序列化所需的无参构造器 */
    public HardState() {}

    /**
     * 创建一个硬状态快照。
     *
     * @param currentTerm 当前任期号，首次启动时为 0
     * @param votedFor    已投票的 Candidate ID，未投票时为 null
     * @param commitIndex 已提交的最高 index，首次启动时为 0
     */
    public HardState(long currentTerm, String votedFor, long commitIndex) {
        this.currentTerm = currentTerm;
        this.votedFor = votedFor;
        this.commitIndex = commitIndex;
    }

    public long getCurrentTerm() { return currentTerm; }
    public void setCurrentTerm(long currentTerm) { this.currentTerm = currentTerm; }
    public String getVotedFor() { return votedFor; }
    public void setVotedFor(String votedFor) { this.votedFor = votedFor; }
    public long getCommitIndex() { return commitIndex; }
    public void setCommitIndex(long commitIndex) { this.commitIndex = commitIndex; }
}
