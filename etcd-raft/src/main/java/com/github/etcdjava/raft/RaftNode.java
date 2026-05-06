package com.github.etcdjava.raft;

import com.github.etcdjava.storage.*;
import com.github.etcdjava.raft.message.*;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Raft 共识协议的核心实现，管理节点状态机（Follower/Candidate/Leader）的转换和 RPC 处理。
 *
 * <p>RaftNode 实现了 Raft 论文（"In Search of an Understandable Consensus Algorithm"，
 * Ongaro &amp; Ousterhout, 2014）中描述的完整协议，包括：
 * <ul>
 *   <li>领导者选举（§5.2）：随机选举超时、RequestVote RPC、多数票决</li>
 *   <li>日志复制（§5.3）：AppendEntries RPC、一致性检查、commitIndex 推进</li>
 *   <li>安全性保证（§5.4）：选举限制（只有最新日志的节点才能成为 Leader）、
 *       Leader 只提交当前 term 的日志（Figure 8 安全性）</li>
 *   <li>日志压缩（§7）：快照生成和 InstallSnapshot RPC</li>
 * </ul>
 *
 * <p>事件循环设计：所有状态修改（term、votedFor、state、commitIndex 等）均在
 * 单一事件循环线程（raft-event-loop）中执行，避免并发修改导致的竞态条件。
 * 外部 RPC 处理方法（handleVoteRequest、handleAppendEntries 等）通过
 * {@code scheduler.submit().get()} 将任务投递到事件循环线程同步执行。
 *
 * <p>对应真实 etcd：真实 etcd 的 Raft 实现位于 {@code go.etcd.io/raft} 包的 {@code raft.go}，
 * 使用消息驱动（message-passing）模型。本实现使用事件循环 + CompletableFuture 模型，
 * 语义等价但实现风格不同。
 *
 * <p>线程模型：
 * <ul>
 *   <li>raft-event-loop：单线程，处理所有状态转换和计时器触发</li>
 *   <li>HTTP 处理线程：调用 handle* 方法，通过 scheduler.submit 投递到事件循环</li>
 *   <li>CompletableFuture 线程池：执行 RPC 调用（不修改状态），结果回调投递到事件循环</li>
 * </ul>
 */
public class RaftNode {

    private final RaftConfig config;
    private final Storage storage;
    private final RaftLog raftLog;
    private RaftRPC rpc;
    private final StateMachine stateMachine;

    // ---- 持久化状态（崩溃恢复后必须准确还原，响应 RPC 前必须持久化）----

    /** 节点见过的最大任期号，单调递增，收到更高 term 时立即更新并持久化 */
    private volatile long currentTerm;
    /** 本任期内投票给的 Candidate ID，每个 term 最多投一票，null 表示未投票 */
    private volatile String votedFor;

    // ---- 易失状态（崩溃后可重建，无需持久化）----

    /** 节点当前角色：FOLLOWER（初始）/ CANDIDATE（选举中）/ LEADER */
    private volatile RaftState state;
    /** 当前已知的 Leader 节点 ID，用于将客户端请求重定向到 Leader */
    private volatile String leaderId;
    /** 已提交的最高日志 index，持久化在 HardState 中 */
    private volatile long commitIndex;

    // ---- Leader 专用状态（只在 becomeLeader() 后有效）----

    /**
     * 每个 Follower 的下一个要发送的日志 index（nextIndex[]）。
     * 初始化为 Leader 的 lastIndex + 1，AppendEntries 失败时递减重试。
     * Raft 论文引用：§5.3 — Leader 为每个 Follower 维护 nextIndex，
     * 初始化为 Leader 日志末尾的下一个 index。
     */
    private Map<String, Long> nextIndex;   // follower → 下一个要发送的 index

    /**
     * 每个 Follower 已确认复制的最高日志 index（matchIndex[]）。
     * 初始化为 0，AppendEntries 成功时更新为响应中的 matchIndex。
     * Leader 通过多数派的 matchIndex 推进 commitIndex。
     * Raft 论文引用：§5.3 — Leader 为每个 Follower 维护 matchIndex，
     * 初始化为 0（保守估计），成功复制后更新。
     */
    private Map<String, Long> matchIndex;  // follower → 已确认的最高 index

    /**
     * Leader 等待日志提交的 pending futures。
     * Key 为日志 index，Value 为客户端 propose() 调用返回的 CompletableFuture。
     * 当日志在 applyCommittedEntries() 中被 apply 时，对应的 future 被 complete。
     */
    private final ConcurrentHashMap<Long, CompletableFuture<Long>> pendingProposals =
        new ConcurrentHashMap<>();

    /**
     * 单一事件循环线程（raft-event-loop）。
     * 所有 Raft 状态修改均在此线程中执行，消除并发竞态。
     * 使用 ScheduledExecutorService 支持延迟任务（选举超时）和周期任务（心跳）。
     */
    private final ScheduledExecutorService scheduler =
        Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "raft-event-loop");
            t.setDaemon(true);  // 守护线程，JVM 退出时自动终止
            return t;
        });

    /** 选举超时计时器，Follower/Candidate 在超时后发起选举 */
    private ScheduledFuture<?> electionTimer;
    /** 心跳计时器，Leader 定期向所有 Follower 发送心跳 */
    private ScheduledFuture<?> heartbeatTimer;

    /** 用于生成随机选举超时，避免多节点同时发起选举（选票分裂） */
    private final Random random = new Random();

    /**
     * 创建 RaftNode 实例，从持久化存储恢复 Raft 状态。
     *
     * <p>构造器从 HardState 恢复 currentTerm、votedFor 和 commitIndex，
     * 确保节点重启后能正确参与 Raft 协议（不会以过期 term 投票或重复投票）。
     * 节点初始状态为 FOLLOWER，等待 start() 启动选举计时器。
     *
     * @param config       Raft 配置（节点 ID、集群拓扑、超时参数）
     * @param storage      持久化存储（WAL + 快照）
     * @param rpc          节点间 RPC 通信接口
     * @param stateMachine 应用层状态机（KV 存储等）
     */
    public RaftNode(RaftConfig config, Storage storage, RaftRPC rpc, StateMachine stateMachine) {
        this.config = config;
        this.storage = storage;
        this.raftLog = new RaftLog(storage);
        this.rpc = rpc;
        this.stateMachine = stateMachine;

        // 从持久化存储恢复 Raft 硬状态，保证崩溃恢复后的正确性
        HardState hs = storage.loadHardState();
        this.currentTerm = hs.getCurrentTerm();
        this.votedFor = hs.getVotedFor();
        this.commitIndex = hs.getCommitIndex();

        // 节点启动时始终作为 Follower，等待 Leader 的心跳或选举超时
        this.state = RaftState.FOLLOWER;
        this.nextIndex = new HashMap<>();
        this.matchIndex = new HashMap<>();
    }

    /**
     * 启动 RaftNode：恢复快照和已提交日志，然后启动选举计时器。
     *
     * <p>启动顺序：
     * <ol>
     *   <li>若存在快照，将快照应用到状态机（替代逐条重放快照前的日志）</li>
     *   <li>重放快照之后到 commitIndex 的已提交日志（这些日志已提交但未 apply）</li>
     *   <li>启动选举计时器（开始等待 Leader 心跳，超时则发起选举）</li>
     * </ol>
     */
    public void start() {
        // 恢复快照：若存在快照，直接应用到状态机，跳过快照之前的日志重放
        Snapshot snap = storage.loadSnapshot();
        if (!snap.isEmpty()) {
            stateMachine.applySnapshot(snap.getData());
            raftLog.advanceApplied(snap.getMeta().getLastIncludedIndex());
        }
        // 重放快照之后到 commitIndex 的已提交日志（崩溃前已提交但未 apply 的条目）
        applyCommittedEntries();
        // 启动选举计时器，进入 Follower 等待状态
        resetElectionTimer();
    }

    /**
     * 重置选举超时计时器。
     *
     * <p>以下情况需要重置计时器：收到 Leader 的 AppendEntries、投票给某个 Candidate、
     * Candidate 选举失败后、节点启动时。超时时间在
     * [electionTimeoutMinMs, electionTimeoutMaxMs) 范围内随机选取，
     * 随机化是避免多节点同时选举（选票分裂）的关键机制。
     *
     * <p>Raft 论文引用：§5.2 — 使用随机选举超时来确保选票分裂很少发生，
     * 且能够快速解决。
     */
    private void resetElectionTimer() {
        if (electionTimer != null) {
            electionTimer.cancel(false);  // false：不中断正在执行的任务
        }
        // 随机选举超时：避免多节点同时发起选举
        int timeout = config.getElectionTimeoutMinMs()
            + random.nextInt(config.getElectionTimeoutMaxMs() - config.getElectionTimeoutMinMs());
        electionTimer = scheduler.schedule(this::startElection, timeout, TimeUnit.MILLISECONDS);
    }

    /**
     * 启动心跳计时器（仅 Leader 调用）。
     *
     * <p>Leader 以 heartbeatIntervalMs 为间隔，定期向所有 Follower 发送 AppendEntries，
     * 维持 Leader 权威并防止 Follower 触发选举超时。
     * 心跳间隔必须远小于选举超时（通常为 1/3 以下）。
     */
    private void startHeartbeatTimer() {
        if (heartbeatTimer != null) {
            heartbeatTimer.cancel(false);
        }
        // scheduleAtFixedRate：以固定频率（不受任务执行时间影响）发送心跳
        heartbeatTimer = scheduler.scheduleAtFixedRate(
            this::sendHeartbeats, 0, config.getHeartbeatIntervalMs(), TimeUnit.MILLISECONDS);
    }

    /**
     * 停止心跳计时器（转为 Follower 时调用）。
     */
    private void stopHeartbeatTimer() {
        if (heartbeatTimer != null) {
            heartbeatTimer.cancel(false);
            heartbeatTimer = null;
        }
    }

    /**
     * 停止 RaftNode，取消所有待处理的 propose futures，关闭事件循环线程。
     *
     * <p>调用此方法后，所有未提交的 propose() 调用将以 RaftException 异常完成。
     * 等待最多 2 秒让事件循环线程优雅退出，超时则强制终止。
     */
    public void stop() {
        // 取消所有未完成的 pending proposals，通知等待的客户端
        pendingProposals.values().forEach(f ->
            f.completeExceptionally(new RaftException("node stopped")));
        pendingProposals.clear();
        scheduler.shutdown();
        try {
            if (!scheduler.awaitTermination(2, TimeUnit.SECONDS)) {
                scheduler.shutdownNow();
            }
        } catch (InterruptedException e) {
            scheduler.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }

    /**
     * 发起领导者选举（Follower 选举超时后调用）。
     *
     * <p>选举流程（Raft 论文 §5.2）：
     * <ol>
     *   <li>转为 CANDIDATE 状态，term 自增，投票给自己并持久化</li>
     *   <li>并行向所有其他节点发送 RequestVote RPC</li>
     *   <li>收到多数票（含自己）后调用 becomeLeader()</li>
     *   <li>若收到更高 term 的响应，立即转为 Follower</li>
     *   <li>若选举超时（未获多数票），重置计时器等待下一轮选举</li>
     * </ol>
     *
     * <p>单节点集群优化：自投一票已满足 quorum，直接成为 Leader，无需等待 RPC 响应。
     *
     * <p>Raft 论文引用：§5.2 — 候选人发起选举：增加当前任期，转为候选人状态，
     * 为自己投票，并向集群中的每个其他服务器并行发送 RequestVote RPC。
     */
    private void startElection() {
        // 状态转换：FOLLOWER/CANDIDATE → CANDIDATE
        state = RaftState.CANDIDATE;
        // currentTerm++ 虽然是非原子操作，但所有状态变更都在单一 raft-event-loop 线程中执行，
        // 不存在并发修改，SpotBugs VO_VOLATILE_INCREMENT 警告可忽略。
        currentTerm++;            // term 自增：每轮选举使用新 term
        votedFor = config.getNodeId();  // 自投一票：Candidate 总是先投给自己
        persistHardState();       // 必须在响应 RPC 之前持久化，防止重启后重复投票

        long lastLogIndex = raftLog.getLastIndex();
        long lastLogTerm = raftLog.getLastTerm();
        VoteRequest req = new VoteRequest(currentTerm, config.getNodeId(), lastLogIndex, lastLogTerm);

        AtomicLong grantedVotes = new AtomicLong(1);  // 自投一票，从 1 开始计数
        int quorum = quorumSize();           // 需要的最少票数（多数派）
        long termAtStart = currentTerm;      // 捕获当前 term，用于回调中验证选举是否仍有效

        for (String peerId : config.getPeers().keySet()) {
            if (peerId.equals(config.getNodeId())) continue;  // 跳过自己
            final String pid = peerId;
            // 异步发送 RequestVote RPC，避免阻塞事件循环
            CompletableFuture.supplyAsync(() -> {
                try { return rpc.requestVote(pid, req); }
                catch (Exception e) { return new VoteResponse(0, false); }  // 网络错误：视为未投票
            }).thenAccept(resp -> scheduler.execute(() -> {
                // 回调投递到事件循环线程，保证状态修改的线程安全
                if (state != RaftState.CANDIDATE || currentTerm != termAtStart) return;  // 选举已过期
                if (resp.getTerm() > currentTerm) {
                    // 发现更高 term：立即降为 Follower（可能有新 Leader 已产生）
                    becomeFollower(resp.getTerm());
                    return;
                }
                if (resp.isGranted() && grantedVotes.incrementAndGet() >= quorum) {
                    // 获得多数票：成为 Leader
                    becomeLeader();
                }
            }));
        }

        // 单节点集群：自投一票已满足 quorum，直接成为 Leader，无需等待 RPC 响应
        if (grantedVotes.get() >= quorum) {
            becomeLeader();
            return;
        }

        // 重置选举计时器：若本轮选举未获多数票（如选票分裂），等待随机超时后重试
        resetElectionTimer();
    }

    /**
     * 计算集群的 quorum 大小（多数派所需的最少节点数）。
     *
     * <p>quorum = 总节点数 / 2 + 1（向下取整后加一）。
     * 例如：3 节点集群 quorum=2，5 节点集群 quorum=3。
     * config.getPeers() 包含本节点自身，因此总节点数 = peers.size()。
     *
     * @return quorum 大小
     */
    // config.getPeers() 包含本节点自身，所以总节点数 = peers.size()
    private int quorumSize() {
        return config.getPeers().size() / 2 + 1;
    }

    /**
     * 转为 Follower 状态（收到更高 term 时调用）。
     *
     * <p>Raft 规则：任何节点收到 term &gt; currentTerm 的消息时，必须立即转为 Follower，
     * 更新 term 并清空 votedFor（新 term 中尚未投票）。
     *
     * <p>Raft 论文引用：§5.1 — 如果服务器收到的 RPC 请求或响应包含的任期号 T &gt; currentTerm，
     * 则将 currentTerm 设置为 T，并转为 Follower 状态。
     *
     * @param term 触发降级的更高任期号
     */
    private void becomeFollower(long term) {
        // 状态转换：CANDIDATE/LEADER → FOLLOWER
        state = RaftState.FOLLOWER;
        currentTerm = term;
        votedFor = null;  // 新 term 中尚未投票，清空 votedFor
        persistHardState();
        stopHeartbeatTimer();   // 不再是 Leader，停止心跳
        resetElectionTimer();   // 重置选举超时，等待新 Leader 的心跳
    }

    /**
     * 转为 Leader 状态（获得多数票后调用）。
     *
     * <p>成为 Leader 后的初始化（Raft 论文 §5.3）：
     * <ul>
     *   <li>nextIndex[i] = Leader 的 lastIndex + 1（乐观估计）</li>
     *   <li>matchIndex[i] = 0（保守估计）</li>
     * </ul>
     * 初始化后立即启动心跳计时器，向所有 Follower 发送心跳，建立 Leader 权威。
     *
     * <p>Raft 论文引用：§5.2 — 成为 Leader 后，Leader 为每个服务器初始化 nextIndex 为
     * Leader 日志末尾的下一个 index（lastIndex + 1），matchIndex 初始化为 0。
     */
    private void becomeLeader() {
        // 状态转换：CANDIDATE → LEADER
        state = RaftState.LEADER;
        leaderId = config.getNodeId();
        stopHeartbeatTimer();  // 先停止可能存在的旧心跳（防御性编程）
        if (electionTimer != null) {
            electionTimer.cancel(false);  // Leader 不需要选举计时器
        }
        // 初始化 nextIndex 和 matchIndex（Leader 专用状态）
        long lastIndex = raftLog.getLastIndex();
        for (String peerId : config.getPeers().keySet()) {
            if (!peerId.equals(config.getNodeId())) {
                // nextIndex 初始化为 lastIndex + 1（乐观估计，AppendEntries 失败时递减）
                nextIndex.put(peerId, lastIndex + 1);
                // matchIndex 初始化为 0（保守估计，不知道 Follower 的日志状态）
                matchIndex.put(peerId, 0L);
            }
        }
        startHeartbeatTimer();  // 立即开始发送心跳，建立 Leader 权威
    }

    /**
     * 持久化当前的 Raft 硬状态（currentTerm、votedFor、commitIndex）到 WAL。
     *
     * <p>必须在以下操作之前调用：响应 RequestVote 并投票之前、发起选举之后、
     * commitIndex 推进之后。
     */
    private void persistHardState() {
        storage.saveHardState(new HardState(currentTerm, votedFor, commitIndex));
    }

    /**
     * 向所有 Follower 发送心跳（Leader 定期调用）。
     *
     * <p>心跳本质上是 entries 可能为空的 AppendEntries RPC，复用 sendAppendEntries()，
     * 同时携带待复制的日志条目（若有），提高日志复制的及时性。
     */
    private void sendHeartbeats() {
        if (state != RaftState.LEADER) {
            return;
        }
        for (String peerId : config.getPeers().keySet()) {
            if (peerId.equals(config.getNodeId())) {
                continue;
            }
            sendAppendEntries(peerId);
        }
    }

    /**
     * 向指定 Follower 发送 AppendEntries RPC（日志复制或心跳）。
     *
     * <p>发送逻辑：
     * <ol>
     *   <li>计算 prevLogIndex = nextIndex[peerId] - 1</li>
     *   <li>若 prevLogIndex 已被快照截断，改为发送 InstallSnapshot</li>
     *   <li>获取 [nextIndex[peerId], lastIndex+1) 范围内的日志条目</li>
     *   <li>异步发送 AppendEntries RPC，响应处理在事件循环线程中执行</li>
     * </ol>
     *
     * <p>InstallSnapshot 触发条件：prevLogIndex &lt; snapshot.lastIncludedIndex，
     * 即 Follower 需要的日志条目已被 Leader 压缩为快照，无法通过日志追赶。
     *
     * <p>Raft 论文引用：§5.3 — Leader 维护 nextIndex，若 AppendEntries 失败则递减重试；
     * §7 — 若 nextIndex 对应的日志已被快照截断，改为发送 InstallSnapshot。
     *
     * @param peerId 目标 Follower 节点 ID
     */
    private void sendAppendEntries(String peerId) {
        long next = nextIndex.getOrDefault(peerId, raftLog.getLastIndex() + 1);
        long prevLogIndex = next - 1;

        // 检查 prevLogIndex 是否已被快照截断：若是，必须发送快照而非日志
        Snapshot currentSnapshot = storage.loadSnapshot();
        if (prevLogIndex < currentSnapshot.getMeta().getLastIncludedIndex()) {
            // Follower 落后太多，prevLogIndex 对应的日志已被快照覆盖
            sendInstallSnapshot(peerId, currentSnapshot);
            return;
        }

        long prevLogTerm;
        try {
            prevLogTerm = prevLogIndex > 0 ? raftLog.getTerm(prevLogIndex) : 0;
        } catch (Exception e) {
            // prevLogIndex 对应条目不可达（可能因并发快照导致），改为发送快照
            sendInstallSnapshot(peerId, currentSnapshot);
            return;
        }

        // 获取从 nextIndex 到日志末尾的所有条目（空列表时为心跳）
        List<LogEntry> entries = raftLog.getEntries(next, raftLog.getLastIndex() + 1);

        AppendEntriesRequest req = new AppendEntriesRequest();
        req.setTerm(currentTerm);
        req.setLeaderId(config.getNodeId());
        req.setPrevLogIndex(prevLogIndex);
        req.setPrevLogTerm(prevLogTerm);
        req.setEntries(entries);
        req.setLeaderCommit(commitIndex);  // 告知 Follower 当前的 commitIndex

        long termAtSend = currentTerm;  // 捕获发送时的 term，用于回调验证
        CompletableFuture.supplyAsync(() -> {
            try { return rpc.appendEntries(peerId, req); }
            catch (Exception e) { return new AppendEntriesResponse(0, false, 0); }
        }).thenAccept(resp -> scheduler.execute(() -> {
            // 所有状态修改在事件循环线程中执行
            if (state != RaftState.LEADER || currentTerm != termAtSend) return;  // 已不是 Leader
            if (resp.getTerm() > currentTerm) {
                // 发现更高 term：有新 Leader，立即降为 Follower
                becomeFollower(resp.getTerm());
                return;
            }
            if (resp.isSuccess()) {
                // 复制成功：更新 matchIndex 和 nextIndex
                matchIndex.put(peerId, resp.getMatchIndex());
                nextIndex.put(peerId, resp.getMatchIndex() + 1);
                advanceCommitIndex();  // 检查是否可以推进 commitIndex
            } else {
                // 复制失败（日志不匹配）：递减 nextIndex，下次心跳时重试
                nextIndex.put(peerId, Math.max(1, next - 1));
            }
        }));
    }

    /**
     * 向指定 Follower 发送 InstallSnapshot RPC（快照安装）。
     *
     * <p>当 Follower 落后太多（nextIndex 对应的日志已被 Leader 快照截断）时调用。
     * 快照发送成功后，更新 nextIndex 和 matchIndex 为快照的 lastIncludedIndex，
     * 后续可以继续通过 AppendEntries 复制快照之后的日志。
     *
     * <p>Raft 论文引用：§7 — 如果 nextIndex &lt;= lastIncludedIndex（日志已被快照截断），
     * Leader 发送 InstallSnapshot RPC 而不是 AppendEntries。
     *
     * @param peerId   目标 Follower 节点 ID
     * @param snapshot 要发送的快照（Leader 当前的最新快照）
     */
    private void sendInstallSnapshot(String peerId, Snapshot snapshot) {
        InstallSnapshotRequest req = new InstallSnapshotRequest();
        req.setTerm(currentTerm);
        req.setLeaderId(config.getNodeId());
        req.setLastIncludedIndex(snapshot.getMeta().getLastIncludedIndex());
        req.setLastIncludedTerm(snapshot.getMeta().getLastIncludedTerm());
        req.setData(snapshot.getData());

        long termAtSend = currentTerm;
        CompletableFuture.supplyAsync(() -> {
            try { return rpc.installSnapshot(peerId, req); }
            catch (Exception e) { return new InstallSnapshotResponse(0); }
        }).thenAccept(resp -> scheduler.execute(() -> {
            if (state != RaftState.LEADER || currentTerm != termAtSend) {
                return;
            }
            if (resp.getTerm() > currentTerm) {
                becomeFollower(resp.getTerm());
                return;
            }
            // 快照发送成功：更新 nextIndex 和 matchIndex 为快照边界
            // Follower 现在拥有到 snapIndex 为止的完整状态，后续可继续通过 AppendEntries 追赶
            long snapIndex = snapshot.getMeta().getLastIncludedIndex();
            nextIndex.put(peerId, snapIndex + 1);
            matchIndex.put(peerId, snapIndex);
        }));
    }

    /**
     * 尝试推进 commitIndex（Leader 在 AppendEntries 成功后调用）。
     *
     * <p>推进规则：
     * <ol>
     *   <li>收集所有节点（含 Leader 自身）的 matchIndex，升序排序</li>
     *   <li>取第 (size - quorum) 个元素作为候选 newCommit（至少 quorum 个节点已复制）</li>
     *   <li>安全性检查：只有当 raftLog.getTerm(newCommit) == currentTerm 时才推进</li>
     * </ol>
     *
     * <p>安全性约束（Raft 论文 §5.4.2 Figure 8）：Leader 不能直接提交旧 term 的日志，
     * 即使它们已被多数派复制。原因：旧 term 的日志可能被后续 Leader 覆盖，
     * 若直接提交会导致两个节点在相同 index apply 不同命令，违反安全性。
     * 解决方案：Leader 只能通过"当前 term 的日志被多数派复制"来间接提交旧 term 的日志。
     *
     * <p>Raft 论文引用：§5.3 — Leader 将 commitIndex 设置为已在多数服务器上存储的最大 index；
     * §5.4.2（Figure 8）— 只有当前任期的日志条目才能通过计数副本数来提交。
     */
    private void advanceCommitIndex() {
        // 收集所有节点的 matchIndex（Leader 自身的 matchIndex = lastIndex）
        List<Long> matches = new ArrayList<>();
        matches.add(raftLog.getLastIndex());  // Leader 自身：已复制到 lastIndex
        for (long m : matchIndex.values()) matches.add(m);
        // 升序排序，取第 (size - quorum) 个元素（即多数派的最小 matchIndex）
        // 例如：5 节点集群，matches=[1,2,3,4,5]，quorum=3，取 matches[5-3]=matches[2]=3
        Collections.sort(matches);
        long newCommit = matches.get(matches.size() - quorumSize());
        // 安全性约束（Raft 论文 Figure 8）：
        // 只有当 newCommit 处的日志 term == currentTerm 时才提交。
        // 不能直接提交旧 term 的日志，即使它们已被多数派复制。
        if (newCommit > commitIndex
                && newCommit <= raftLog.getLastIndex()
                && raftLog.getTerm(newCommit) == currentTerm) {
            commitIndex = newCommit;
            raftLog.setCommitted(commitIndex);
            persistHardState();          // 持久化新的 commitIndex
            applyCommittedEntries();     // 将新提交的条目应用到状态机
        }
    }

    /**
     * 将已提交但尚未 apply 的日志条目应用到状态机。
     *
     * <p>遍历 (applied, committed] 范围内的所有条目，依次调用 stateMachine.apply()，
     * 并通知等待该 index 提交的 propose() 调用者（完成对应的 CompletableFuture）。
     * apply 完成后检查是否需要触发快照。
     */
    private void applyCommittedEntries() {
        List<LogEntry> toApply = raftLog.nextEntriesToApply();
        for (LogEntry entry : toApply) {
            stateMachine.apply(entry);              // 应用到状态机（KVStore）
            raftLog.advanceApplied(entry.getIndex());  // 推进 applied index
            // 通知等待此 index 提交的 propose() 调用者
            CompletableFuture<Long> pending = pendingProposals.remove(entry.getIndex());
            if (pending != null) {
                pending.complete(entry.getIndex());  // 客户端可以收到写入成功的响应
            }
        }
        // 检查是否需要触发快照（日志积累超过阈值，压缩以释放空间）
        maybeSnapshot();
    }

    /**
     * 检查是否需要触发快照，若满足条件则生成并保存快照。
     *
     * <p>触发条件：(appliedIndex - snapshotIndex) &gt;= snapshotThreshold。
     * 快照阈值为 0 或负数时禁用自动快照。
     *
     * <p>Raft 论文引用：§7 — 每个节点独立决定何时进行快照，通常基于日志大小阈值。
     */
    private void maybeSnapshot() {
        long appliedIndex = raftLog.getApplied();
        Snapshot currentSnap = storage.loadSnapshot();
        long snapshotIndex = currentSnap.isEmpty() ? 0L
            : currentSnap.getMeta().getLastIncludedIndex();
        // 自上次快照以来 apply 的条目数超过阈值时触发快照
        if (config.getSnapshotThreshold() > 0
                && appliedIndex - snapshotIndex >= config.getSnapshotThreshold()) {
            triggerSnapshot(appliedIndex);
        }
    }

    /**
     * 生成并保存快照，截断快照之前的 WAL 日志。
     *
     * @param appliedIndex 当前已 apply 的最高日志 index，快照覆盖到此 index
     */
    private void triggerSnapshot(long appliedIndex) {
        byte[] snapshotData = stateMachine.takeSnapshot();  // 序列化当前状态机状态
        long appliedTerm = raftLog.getTerm(appliedIndex);
        SnapshotMeta meta = new SnapshotMeta(appliedIndex, appliedTerm);
        Snapshot snapshot = new Snapshot(meta, snapshotData);
        // saveSnapshot 内部会截断快照之前的 WAL 日志，释放磁盘空间
        storage.saveSnapshot(snapshot);
    }

    /**
     * 处理来自 Candidate 的 RequestVote RPC（Follower/Candidate 调用）。
     *
     * <p>投票决策逻辑（Raft 论文 §5.2 + §5.4）：
     * <ol>
     *   <li>若 req.term &gt; currentTerm：更新 term，转为 Follower</li>
     *   <li>投票条件（同时满足）：req.term == currentTerm、votedFor 为 null 或已投给此 Candidate、
     *       Candidate 的日志至少和本节点一样新（isUpToDate 检查）</li>
     *   <li>投票后重置选举计时器（避免立即发起另一轮选举）</li>
     * </ol>
     *
     * <p>Raft 论文引用：§5.2 — 每个服务器在给定任期内最多投一票，先到先得；
     * §5.4 — 选举限制：投票方拒绝日志不如自己新的候选人的投票请求。
     *
     * @param req Candidate 发来的投票请求
     * @return 包含 currentTerm 和 granted 字段的投票响应
     */
    public VoteResponse handleVoteRequest(VoteRequest req) {
        try {
            return scheduler.submit(() -> {
                // 收到更高 term：立即更新 term 并转为 Follower
                if (req.getTerm() > currentTerm) {
                    becomeFollower(req.getTerm());
                }
                boolean granted = false;
                if (req.getTerm() == currentTerm
                        && (votedFor == null || votedFor.equals(req.getCandidateId()))
                        && raftLog.isUpToDate(req.getLastLogIndex(), req.getLastLogTerm())) {
                    // 满足所有投票条件：投票给此 Candidate
                    votedFor = req.getCandidateId();
                    persistHardState();   // 持久化 votedFor，防止重启后重复投票
                    resetElectionTimer(); // 重置选举计时器，给 Candidate 足够时间收集选票
                    granted = true;
                }
                return new VoteResponse(currentTerm, granted);
            }).get();
        } catch (InterruptedException | ExecutionException e) {
            throw new RaftException("handleVoteRequest failed", e);
        }
    }

    /**
     * 处理来自 Leader 的 AppendEntries RPC（Follower 调用）。
     *
     * <p>处理逻辑（Raft 论文 §5.3）：
     * <ol>
     *   <li>拒绝过期 term 的请求（req.term &lt; currentTerm）</li>
     *   <li>若 req.term &gt; currentTerm 或当前不是 Follower：转为 Follower，更新 term</li>
     *   <li>更新 leaderId，重置选举计时器</li>
     *   <li>日志一致性检查：matchLog(prevLogIndex, prevLogTerm)；失败则拒绝</li>
     *   <li>追加日志：appendFromLeader 处理冲突截断和新条目追加</li>
     *   <li>更新 commitIndex：min(leaderCommit, lastIndex)，然后 apply 新提交的条目</li>
     * </ol>
     *
     * <p>Raft 论文引用：§5.3 — AppendEntries RPC 实现：如果 prevLogIndex 处的 term 不匹配，
     * 返回 false；如果现有条目与新条目冲突，删除冲突条目；追加所有新条目；
     * 如果 leaderCommit &gt; commitIndex，更新 commitIndex。
     *
     * @param req Leader 发来的日志复制/心跳请求
     * @return 包含 term、success 和 matchIndex 的响应
     */
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest req) {
        try {
            return scheduler.submit(() -> {
                // 拒绝过期 term 的请求（来自旧 Leader 的过期消息）
                if (req.getTerm() < currentTerm) {
                    return new AppendEntriesResponse(currentTerm, false, 0);
                }
                // 收到更高 term 或当前不是 Follower（如 Candidate 收到新 Leader 的心跳）：转为 Follower
                if (req.getTerm() > currentTerm || state != RaftState.FOLLOWER) {
                    becomeFollower(req.getTerm());
                }
                leaderId = req.getLeaderId();  // 记录当前 Leader，用于客户端重定向
                resetElectionTimer();          // 重置选举计时器：收到合法 Leader 的消息

                // 日志一致性检查：验证 prevLogIndex 处的 term 是否匹配
                if (!raftLog.matchLog(req.getPrevLogIndex(), req.getPrevLogTerm())) {
                    // 一致性检查失败：Follower 的日志与 Leader 不一致，Leader 收到 false 后会递减 nextIndex 重试
                    return new AppendEntriesResponse(currentTerm, false, 0);
                }
                // 追加日志：自动处理冲突截断（如有）
                raftLog.appendFromLeader(req.getPrevLogIndex(), req.getEntries());

                // 更新 commitIndex：取 leaderCommit 和本地 lastIndex 的最小值
                if (req.getLeaderCommit() > commitIndex) {
                    commitIndex = Math.min(req.getLeaderCommit(), raftLog.getLastIndex());
                    raftLog.setCommitted(commitIndex);
                    persistHardState();
                    applyCommittedEntries();  // 应用新提交的条目到状态机
                }
                // 返回成功，携带当前 lastIndex（Leader 用此更新 matchIndex[follower]）
                return new AppendEntriesResponse(currentTerm, true, raftLog.getLastIndex());
            }).get();
        } catch (InterruptedException | ExecutionException e) {
            throw new RaftException("handleAppendEntries failed", e);
        }
    }

    /**
     * 处理来自 Leader 的 InstallSnapshot RPC（Follower 调用）。
     *
     * <p>处理逻辑（Raft 论文 §7）：
     * <ol>
     *   <li>拒绝过期 term 的请求</li>
     *   <li>转为 Follower，保存快照到持久化存储（截断快照之前的 WAL 日志）</li>
     *   <li>将快照应用到状态机（替换当前状态）</li>
     *   <li>更新 commitIndex 和 applied 到快照的 lastIncludedIndex</li>
     * </ol>
     *
     * <p>Raft 论文引用：§7 — 收到 InstallSnapshot 后，Follower 用快照替换自己的状态机，
     * 并将 lastApplied 和 commitIndex 设置为 lastIncludedIndex。
     *
     * @param req Leader 发来的快照安装请求
     * @return 包含 currentTerm 的响应（Leader 用此检测是否已过期）
     */
    public InstallSnapshotResponse handleInstallSnapshot(InstallSnapshotRequest req) {
        try {
            return scheduler.submit(() -> {
                // 拒绝过期 term 的请求
                if (req.getTerm() < currentTerm) {
                    return new InstallSnapshotResponse(currentTerm);
                }
                becomeFollower(req.getTerm());  // 确保转为 Follower 状态
                leaderId = req.getLeaderId();

                // 保存快照到持久化存储（同时截断快照之前的 WAL 日志）
                SnapshotMeta meta = new SnapshotMeta(req.getLastIncludedIndex(), req.getLastIncludedTerm());
                Snapshot snap = new Snapshot(meta, req.getData());
                storage.saveSnapshot(snap);
                // 将快照应用到状态机（完整替换当前状态）
                stateMachine.applySnapshot(req.getData());
                // 更新 commitIndex 和 applied 到快照边界
                // 必须同时更新 raftLog.committed，否则 nextEntriesToApply() 会用旧值计算
                commitIndex = req.getLastIncludedIndex();
                raftLog.setCommitted(req.getLastIncludedIndex());
                raftLog.advanceApplied(req.getLastIncludedIndex());
                persistHardState();
                return new InstallSnapshotResponse(currentTerm);
            }).get();
        } catch (InterruptedException | ExecutionException e) {
            throw new RaftException("handleInstallSnapshot failed", e);
        }
    }

    /**
     * 提交一条命令到 Raft 日志，返回 Future，在命令被多数派提交（commit）并 apply 到状态机后完成。
     *
     * <p>线性一致性语义：Future.get() 成功返回后，该命令已经被应用到本节点的状态机，
     * 后续的读操作一定能读到这次写入的结果（在同一节点上）。
     *
     * <p>注意：本实现不支持 Leader 将读请求转发给 Follower 后的线性一致性读（ReadIndex 机制）。
     * 直接读 Follower 的本地状态可能返回过期数据（stale read）。
     *
     * @param command 序列化后的命令（KVCommand JSON 字节数组）
     * @return 命令被 commit 并 apply 后 complete 的 Future，包含日志 index；
     *         非 Leader 时 completeExceptionally(RaftException)
     */
    public CompletableFuture<Long> propose(byte[] command) {
        CompletableFuture<Long> future = new CompletableFuture<>();
        scheduler.execute(() -> {
            if (state != RaftState.LEADER) {
                future.completeExceptionally(
                    new RaftException("Not leader, current leader: " + leaderId));
                return;
            }
            long index = raftLog.getLastIndex() + 1;
            LogEntry entry = new LogEntry(index, currentTerm, EntryType.NORMAL, command);
            raftLog.append(Collections.singletonList(entry));
            pendingProposals.put(index, future);  // 注册等待 commit
            // 立即触发一轮复制（不等心跳）
            for (String peerId : config.getPeers().keySet()) {
                if (!peerId.equals(config.getNodeId())) {
                    sendAppendEntries(peerId);
                }
            }
            // 单节点集群直接提交
            if (config.getPeers().size() == 1) {
                advanceCommitIndex();
            }
        });
        return future;
    }

    // ---- Getters（供 HTTP 层调用，读取节点状态）----

    /** 获取当前节点角色（FOLLOWER/CANDIDATE/LEADER） */
    public RaftState getState() { return state; }
    /** 获取当前已知的 Leader 节点 ID（可能为 null，如集群刚启动时） */
    public String getLeaderId() { return leaderId; }
    /** 获取当前任期号 */
    public long getCurrentTerm() { return currentTerm; }
    /** 获取当前已提交的最高日志 index */
    public long getCommitIndex() { return commitIndex; }
    /** 获取本节点 ID */
    public String getNodeId() { return config.getNodeId(); }
}
