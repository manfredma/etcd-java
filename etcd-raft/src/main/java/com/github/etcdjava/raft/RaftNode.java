package com.github.etcdjava.raft;

import com.github.etcdjava.storage.*;
import com.github.etcdjava.raft.message.*;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

public class RaftNode {

    private final RaftConfig config;
    private final Storage storage;
    private final RaftLog raftLog;
    private RaftRPC rpc;
    private final StateMachine stateMachine;

    // 持久化状态
    private volatile long currentTerm;
    private volatile String votedFor;

    // 易失状态
    private volatile RaftState state;
    private volatile String leaderId;
    private volatile long commitIndex;

    // Leader 专用：追踪每个 follower 的复制进度
    private Map<String, Long> nextIndex;   // follower → 下一个要发送的 index
    private Map<String, Long> matchIndex;  // follower → 已确认的最高 index

    // 单一事件循环线程
    private final ScheduledExecutorService scheduler =
        Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "raft-event-loop");
            t.setDaemon(true);
            return t;
        });

    private ScheduledFuture<?> electionTimer;
    private ScheduledFuture<?> heartbeatTimer;

    private final Random random = new Random();

    public RaftNode(RaftConfig config, Storage storage, RaftRPC rpc, StateMachine stateMachine) {
        this.config = config;
        this.storage = storage;
        this.raftLog = new RaftLog(storage);
        this.rpc = rpc;
        this.stateMachine = stateMachine;

        HardState hs = storage.loadHardState();
        this.currentTerm = hs.getCurrentTerm();
        this.votedFor = hs.getVotedFor();
        this.commitIndex = hs.getCommitIndex();

        this.state = RaftState.FOLLOWER;
        this.nextIndex = new HashMap<>();
        this.matchIndex = new HashMap<>();
    }

    public void start() {
        // 恢复快照
        Snapshot snap = storage.loadSnapshot();
        if (!snap.isEmpty()) {
            stateMachine.applySnapshot(snap.getData());
            raftLog.advanceApplied(snap.getMeta().getLastIncludedIndex());
        }
        resetElectionTimer();
    }

    private void resetElectionTimer() {
        if (electionTimer != null) {
            electionTimer.cancel(false);
        }
        int timeout = config.getElectionTimeoutMinMs()
            + random.nextInt(config.getElectionTimeoutMaxMs() - config.getElectionTimeoutMinMs());
        electionTimer = scheduler.schedule(this::startElection, timeout, TimeUnit.MILLISECONDS);
    }

    private void startHeartbeatTimer() {
        if (heartbeatTimer != null) {
            heartbeatTimer.cancel(false);
        }
        heartbeatTimer = scheduler.scheduleAtFixedRate(
            this::sendHeartbeats, 0, config.getHeartbeatIntervalMs(), TimeUnit.MILLISECONDS);
    }

    private void stopHeartbeatTimer() {
        if (heartbeatTimer != null) {
            heartbeatTimer.cancel(false);
            heartbeatTimer = null;
        }
    }

    public void stop() {
        scheduler.shutdownNow();
    }

    private void startElection() {
        state = RaftState.CANDIDATE;
        currentTerm++;
        votedFor = config.getNodeId();
        persistHardState();

        long lastLogIndex = raftLog.getLastIndex();
        long lastLogTerm = raftLog.getLastTerm();
        VoteRequest req = new VoteRequest(currentTerm, config.getNodeId(), lastLogIndex, lastLogTerm);

        AtomicLong grantedVotes = new AtomicLong(1);  // 自投一票
        int quorum = quorumSize();
        long termAtStart = currentTerm;

        for (String peerId : config.getPeers().keySet()) {
            if (peerId.equals(config.getNodeId())) continue;
            final String pid = peerId;
            CompletableFuture.supplyAsync(() -> {
                try { return rpc.requestVote(pid, req); }
                catch (Exception e) { return new VoteResponse(0, false); }
            }).thenAccept(resp -> scheduler.execute(() -> {
                if (state != RaftState.CANDIDATE || currentTerm != termAtStart) return;
                if (resp.getTerm() > currentTerm) {
                    becomeFollower(resp.getTerm());
                    return;
                }
                if (resp.isGranted() && grantedVotes.incrementAndGet() >= quorum) {
                    becomeLeader();
                }
            }));
        }

        resetElectionTimer();
    }

    // config.getPeers() 包含本节点自身，所以总节点数 = peers.size()
    private int quorumSize() {
        return config.getPeers().size() / 2 + 1;
    }

    private void becomeFollower(long term) {
        state = RaftState.FOLLOWER;
        currentTerm = term;
        votedFor = null;
        persistHardState();
        stopHeartbeatTimer();
        resetElectionTimer();
    }

    private void becomeLeader() {
        state = RaftState.LEADER;
        leaderId = config.getNodeId();
        stopHeartbeatTimer();
        if (electionTimer != null) {
            electionTimer.cancel(false);
        }
        // 初始化 nextIndex 和 matchIndex
        long lastIndex = raftLog.getLastIndex();
        for (String peerId : config.getPeers().keySet()) {
            if (!peerId.equals(config.getNodeId())) {
                nextIndex.put(peerId, lastIndex + 1);
                matchIndex.put(peerId, 0L);
            }
        }
        startHeartbeatTimer();
    }

    private void persistHardState() {
        storage.saveHardState(new HardState(currentTerm, votedFor, commitIndex));
    }

    private void sendHeartbeats() {
        if (state != RaftState.LEADER) return;
        for (String peerId : config.getPeers().keySet()) {
            if (peerId.equals(config.getNodeId())) continue;
            sendAppendEntries(peerId);
        }
    }

    private void sendAppendEntries(String peerId) {
        long next = nextIndex.getOrDefault(peerId, raftLog.getLastIndex() + 1);
        long prevLogIndex = next - 1;
        long prevLogTerm = prevLogIndex > 0 ? raftLog.getTerm(prevLogIndex) : 0;
        List<LogEntry> entries = raftLog.getEntries(next, raftLog.getLastIndex() + 1);

        AppendEntriesRequest req = new AppendEntriesRequest();
        req.setTerm(currentTerm);
        req.setLeaderId(config.getNodeId());
        req.setPrevLogIndex(prevLogIndex);
        req.setPrevLogTerm(prevLogTerm);
        req.setEntries(entries);
        req.setLeaderCommit(commitIndex);

        long termAtSend = currentTerm;
        CompletableFuture.supplyAsync(() -> {
            try { return rpc.appendEntries(peerId, req); }
            catch (Exception e) { return new AppendEntriesResponse(0, false, 0); }
        }).thenAccept(resp -> scheduler.execute(() -> {
            if (state != RaftState.LEADER || currentTerm != termAtSend) return;
            if (resp.getTerm() > currentTerm) {
                becomeFollower(resp.getTerm());
                return;
            }
            if (resp.isSuccess()) {
                matchIndex.put(peerId, resp.getMatchIndex());
                nextIndex.put(peerId, resp.getMatchIndex() + 1);
                advanceCommitIndex();
            } else {
                // 递减 nextIndex 重试
                nextIndex.put(peerId, Math.max(1, next - 1));
            }
        }));
    }

    private void advanceCommitIndex() {
        // 找到多数派都已复制的最大 index
        List<Long> matches = new ArrayList<>();
        matches.add(raftLog.getLastIndex());
        for (long m : matchIndex.values()) matches.add(m);
        Collections.sort(matches);
        long newCommit = matches.get(matches.size() - quorumSize());
        // 只提交当前 term 的日志（Raft 安全性要求）
        if (newCommit > commitIndex
                && newCommit <= raftLog.getLastIndex()
                && raftLog.getTerm(newCommit) == currentTerm) {
            commitIndex = newCommit;
            raftLog.setCommitted(commitIndex);
            persistHardState();
            applyCommittedEntries();
        }
    }

    private void applyCommittedEntries() {
        for (LogEntry entry : raftLog.nextEntriesToApply()) {
            stateMachine.apply(entry);
            raftLog.advanceApplied(entry.getIndex());
        }
        // 检查是否需要触发快照
        maybeSnapshot();
    }

    private void maybeSnapshot() {
        long appliedIndex = raftLog.getApplied();
        Snapshot currentSnap = storage.loadSnapshot();
        long snapshotIndex = currentSnap.isEmpty() ? 0L
            : currentSnap.getMeta().getLastIncludedIndex();
        if (config.getSnapshotThreshold() > 0
                && appliedIndex - snapshotIndex >= config.getSnapshotThreshold()) {
            triggerSnapshot(appliedIndex);
        }
    }

    private void triggerSnapshot(long appliedIndex) {
        byte[] snapshotData = stateMachine.takeSnapshot();
        long appliedTerm = raftLog.getTerm(appliedIndex);
        SnapshotMeta meta = new SnapshotMeta(appliedIndex, appliedTerm);
        Snapshot snapshot = new Snapshot(meta, snapshotData);
        // saveSnapshot 内部会截断快照之前的 WAL 日志
        storage.saveSnapshot(snapshot);
    }

    /** Follower/Candidate 处理 VoteRequest */
    public VoteResponse handleVoteRequest(VoteRequest req) {
        try {
            return scheduler.submit(() -> {
                if (req.getTerm() > currentTerm) {
                    becomeFollower(req.getTerm());
                }
                boolean granted = false;
                if (req.getTerm() == currentTerm
                        && (votedFor == null || votedFor.equals(req.getCandidateId()))
                        && raftLog.isUpToDate(req.getLastLogIndex(), req.getLastLogTerm())) {
                    votedFor = req.getCandidateId();
                    persistHardState();
                    resetElectionTimer();
                    granted = true;
                }
                return new VoteResponse(currentTerm, granted);
            }).get();
        } catch (InterruptedException | ExecutionException e) {
            throw new RaftException("handleVoteRequest failed", e);
        }
    }

    /** Follower 处理 AppendEntriesRequest */
    public AppendEntriesResponse handleAppendEntries(AppendEntriesRequest req) {
        try {
            return scheduler.submit(() -> {
                if (req.getTerm() < currentTerm) {
                    return new AppendEntriesResponse(currentTerm, false, 0);
                }
                if (req.getTerm() > currentTerm || state != RaftState.FOLLOWER) {
                    becomeFollower(req.getTerm());
                }
                leaderId = req.getLeaderId();
                resetElectionTimer();

                if (!raftLog.matchLog(req.getPrevLogIndex(), req.getPrevLogTerm())) {
                    return new AppendEntriesResponse(currentTerm, false, 0);
                }
                raftLog.appendFromLeader(req.getPrevLogIndex(), req.getEntries());

                if (req.getLeaderCommit() > commitIndex) {
                    commitIndex = Math.min(req.getLeaderCommit(), raftLog.getLastIndex());
                    raftLog.setCommitted(commitIndex);
                    persistHardState();
                    applyCommittedEntries();
                }
                return new AppendEntriesResponse(currentTerm, true, raftLog.getLastIndex());
            }).get();
        } catch (InterruptedException | ExecutionException e) {
            throw new RaftException("handleAppendEntries failed", e);
        }
    }

    /** 节点处理 InstallSnapshotRequest */
    public InstallSnapshotResponse handleInstallSnapshot(InstallSnapshotRequest req) {
        try {
            return scheduler.submit(() -> {
                if (req.getTerm() < currentTerm) {
                    return new InstallSnapshotResponse(currentTerm);
                }
                becomeFollower(req.getTerm());
                leaderId = req.getLeaderId();

                SnapshotMeta meta = new SnapshotMeta(req.getLastIncludedIndex(), req.getLastIncludedTerm());
                Snapshot snap = new Snapshot(meta, req.getData());
                storage.saveSnapshot(snap);
                stateMachine.applySnapshot(req.getData());
                commitIndex = req.getLastIncludedIndex();
                raftLog.advanceApplied(req.getLastIncludedIndex());
                persistHardState();
                return new InstallSnapshotResponse(currentTerm);
            }).get();
        } catch (InterruptedException | ExecutionException e) {
            throw new RaftException("handleInstallSnapshot failed", e);
        }
    }

    /** Leader 接收客户端写请求，追加到日志，返回 CompletableFuture<Long>（提交的 log index） */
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
            // 立即触发一轮复制（不等心跳）
            for (String peerId : config.getPeers().keySet()) {
                if (!peerId.equals(config.getNodeId())) {
                    sendAppendEntries(peerId);
                }
            }
            future.complete(index);
        });
        return future;
    }

    // Getters for HTTP layer
    public RaftState getState() { return state; }
    public String getLeaderId() { return leaderId; }
    public long getCurrentTerm() { return currentTerm; }
    public long getCommitIndex() { return commitIndex; }
    public String getNodeId() { return config.getNodeId(); }
}
