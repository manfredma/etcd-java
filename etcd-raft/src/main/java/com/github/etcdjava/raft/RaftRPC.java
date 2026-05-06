package com.github.etcdjava.raft;

import com.github.etcdjava.raft.message.*;

/**
 * Raft 节点间 RPC 通信的抽象接口，封装三种 Raft 核心 RPC 消息的发送逻辑。
 *
 * <p>Raft 论文定义了两种主要 RPC：RequestVote 和 AppendEntries，以及一种扩展 RPC：
 * InstallSnapshot（用于日志压缩后的快照传输）。本接口将这三种 RPC 抽象为方法，
 * 使 {@link RaftNode} 与具体的传输协议解耦。
 *
 * <p>接口的主要实现：
 * <ul>
 *   <li>{@link HttpRaftRPC}：基于 HTTP + JSON 的生产实现，通过 OkHttp 发送请求</li>
 *   <li>测试中可使用内存实现（直接调用目标节点的 handle* 方法），避免网络依赖</li>
 * </ul>
 *
 * <p>对应真实 etcd：真实 etcd 使用 gRPC + protobuf 进行节点间通信，
 * 定义在 {@code etcd/api/etcdserverpb/raft_internal.proto}。
 * 本实现使用 HTTP + JSON，牺牲性能换取简洁性。
 *
 * <p>线程模型：RPC 方法由 Raft 事件循环线程发起（通过 CompletableFuture 异步执行），
 * 实现类必须是线程安全的（通常通过 HTTP 客户端的连接池保证）。
 * 方法调用应设置合理的超时时间，避免阻塞事件循环。
 */
public interface RaftRPC {

    /**
     * 向指定节点发送 RequestVote RPC（选举投票请求）。
     *
     * <p>Candidate 在发起选举时调用此方法，请求其他节点为自己投票。
     * 若目标节点不可达，实现类应返回 term=0、granted=false 的响应，而不是抛出异常，
     * 使调用方能优雅处理网络分区场景。
     *
     * <p>Raft 论文引用：§5.2 — RequestVote RPC 由 Candidate 在选举期间发起。
     *
     * @param peerId  目标节点 ID（在 RaftConfig.peers 中有对应地址）
     * @param request 包含 term、candidateId、lastLogIndex、lastLogTerm 的投票请求
     * @return 目标节点的投票响应（term 和 granted 字段）
     * @throws RaftException 网络错误或目标节点返回非 2xx 状态码时抛出
     */
    VoteResponse requestVote(String peerId, VoteRequest request);

    /**
     * 向指定节点发送 AppendEntries RPC（日志复制或心跳）。
     *
     * <p>Leader 通过此方法向 Follower 复制日志条目，或发送空条目作为心跳。
     * 若 entries 为空，此调用等同于心跳，用于维持 Leader 权威并重置 Follower 的选举计时器。
     *
     * <p>Raft 论文引用：§5.3 — AppendEntries RPC 用于日志复制和心跳。
     *
     * @param peerId  目标节点 ID
     * @param request 包含 term、leaderId、prevLogIndex、prevLogTerm、entries、leaderCommit 的请求
     * @return 目标节点的响应（term、success 和 matchIndex 字段）
     * @throws RaftException 网络错误时抛出
     */
    AppendEntriesResponse appendEntries(String peerId, AppendEntriesRequest request);

    /**
     * 向指定节点发送 InstallSnapshot RPC（快照安装）。
     *
     * <p>当 Follower 落后太多（nextIndex 对应的日志已被 Leader 快照截断）时，
     * Leader 通过此方法将完整快照发送给 Follower，替代逐条发送日志条目。
     *
     * <p>Raft 论文引用：§7 — InstallSnapshot RPC 在 Leader 的日志已被压缩时使用，
     * 将快照发送给落后的 Follower。
     *
     * @param peerId  目标节点 ID
     * @param request 包含 term、leaderId、lastIncludedIndex、lastIncludedTerm 和 data 的请求
     * @return 目标节点的响应（term 字段，用于 Leader 检测是否已过期）
     * @throws RaftException 网络错误时抛出
     */
    InstallSnapshotResponse installSnapshot(String peerId, InstallSnapshotRequest request);
}
