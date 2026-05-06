package com.github.etcdjava.raft;

import com.github.etcdjava.storage.LogEntry;
import com.github.etcdjava.storage.Storage;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * Raft 日志管理器，封装日志的提交（commit）和应用（apply）状态追踪。
 *
 * <p>Raft 日志有三个关键 index：
 * <ul>
 *   <li>{@code lastIndex}：日志中最后一条条目的 index（由 Storage 维护）</li>
 *   <li>{@code committed}：已被多数派确认、可以应用到状态机的最高 index</li>
 *   <li>{@code applied}：已实际应用到状态机的最高 index</li>
 * </ul>
 * 三者关系始终满足：applied <= committed <= lastIndex
 *
 * <p>RaftLog 不直接持久化数据，而是委托给 {@link Storage} 接口。
 * RaftLog 负责维护 committed 和 applied 的内存状态，以及实现日志匹配、
 * 冲突截断等 Raft 协议逻辑。
 *
 * <p>对应真实 etcd：真实 etcd 的日志管理位于 {@code go.etcd.io/raft/log.go} 的
 * {@code raftLog} 结构体，本实现是其简化版本，核心逻辑一致。
 *
 * <p>线程模型：所有方法均在 Raft 事件循环线程（raft-event-loop）中调用，
 * 无需额外同步。Storage 层有自己的 synchronized 保护。
 */
public class RaftLog {

    private final Storage storage;
    /**
     * 已提交的最高日志 index（commitIndex）。
     * 初始化时从 HardState 恢复，确保重启后不会重复提交。
     * 只能单调递增，永远不会回退。
     */
    private long committed;
    /**
     * 已应用到状态机的最高日志 index（lastApplied）。
     * 初始化时从快照的 lastIncludedIndex 开始，因为快照之前的日志已通过
     * applySnapshot() 应用，无需重放。
     * 只能单调递增，永远不会回退。
     */
    private long applied;

    /**
     * 创建 RaftLog，从持久化存储中恢复 committed 和 applied 初始值。
     *
     * @param storage 持久化存储接口，用于读写日志条目和状态
     */
    public RaftLog(Storage storage) {
        this.storage = storage;
        // 从 HardState 恢复 commitIndex，避免重启后重复确认已提交的日志
        this.committed = storage.loadHardState().getCommitIndex();
        // applied 从快照位置开始：快照之前的日志已通过 applySnapshot() 消化，
        // 重启后只需重放快照之后到 commitIndex 的日志
        this.applied = storage.loadSnapshot().getMeta().getLastIncludedIndex();
    }

    /**
     * 获取日志中最后一条条目的 index。
     *
     * @return 最后一条日志的 index，若无日志则返回快照的 lastIncludedIndex（最小为 0）
     */
    public long getLastIndex() {
        return storage.getLastIndex();
    }

    /**
     * 获取日志中最后一条条目的 term。
     *
     * <p>用于 startElection() 构造 VoteRequest.lastLogTerm，
     * 以及 isUpToDate() 比较日志新旧。
     *
     * @return 最后一条日志的 term，若无日志则返回 0
     */
    public long getLastTerm() {
        long lastIndex = getLastIndex();
        if (lastIndex == 0) return 0;
        return storage.getTerm(lastIndex);
    }

    /**
     * 获取指定 index 的日志 term。
     *
     * @param index 要查询的日志 index
     * @return 对应的 term 值
     * @throws com.github.etcdjava.storage.StorageException index 不存在时抛出
     */
    public long getTerm(long index) {
        return storage.getTerm(index);
    }

    /**
     * 追加新的日志条目（Leader 接收客户端命令时调用）。
     *
     * <p>Leader 在 propose() 中调用此方法，将客户端命令包装为日志条目追加到本地日志，
     * 然后通过 AppendEntries RPC 复制到所有 Follower。
     *
     * @param entries 要追加的日志条目列表，index 必须紧接 getLastIndex() 之后
     */
    public void append(List<LogEntry> entries) {
        storage.appendEntries(entries);
    }

    /**
     * 查询 [fromIndex, toIndex) 范围内的日志条目。
     *
     * @param fromIndex 起始 index（含）
     * @param toIndex   终止 index（不含）
     * @return 范围内的日志条目列表
     */
    public List<LogEntry> getEntries(long fromIndex, long toIndex) {
        return storage.getEntries(fromIndex, toIndex);
    }

    /**
     * 检查 prevLogIndex 和 prevLogTerm 是否与本地日志一致（AppendEntries 一致性检查）。
     *
     * <p>Raft 论文中的日志匹配属性（Log Matching Property）保证：若两个节点的日志在
     * 某个 index 处有相同的 term，则该 index 之前的所有条目也完全相同。
     * 此方法通过检查 prevLogIndex 处的 term 来验证这一属性。
     *
     * <p>三种情况：
     * <ol>
     *   <li>prevLogIndex=0：表示从日志起始位置追加，无需检查，直接返回 true</li>
     *   <li>prevLogIndex > lastIndex：Follower 的日志比 Leader 期望的短，返回 false</li>
     *   <li>storage.getTerm(prevLogIndex) != prevLogTerm：该位置的 term 不匹配，返回 false</li>
     * </ol>
     *
     * <p>Raft 论文引用：§5.3 — AppendEntries 一致性检查：若日志不包含 prevLogIndex 处
     * term 为 prevLogTerm 的条目，则拒绝该请求。
     *
     * @param prevLogIndex Leader 发来的前一条日志 index（AppendEntriesRequest.prevLogIndex）
     * @param prevLogTerm  Leader 发来的前一条日志 term（AppendEntriesRequest.prevLogTerm）
     * @return true 表示日志匹配，可以追加；false 表示不匹配，需要 Leader 回退 nextIndex
     */
    public boolean matchLog(long prevLogIndex, long prevLogTerm) {
        if (prevLogIndex == 0) return true;  // 从头开始，无需检查
        long lastIndex = getLastIndex();
        if (prevLogIndex > lastIndex) return false;  // Follower 日志比预期短
        return storage.getTerm(prevLogIndex) == prevLogTerm;  // term 必须精确匹配
    }

    /**
     * 追加来自 Leader 的日志条目，自动处理冲突（截断不一致的尾部）。
     *
     * <p>冲突截断逻辑（Raft 论文 §5.3）：
     * <ol>
     *   <li>遍历 Leader 发来的每条条目</li>
     *   <li>若该 index 在本地日志中已存在且 term 相同，则跳过（幂等）</li>
     *   <li>若该 index 在本地日志中已存在但 term 不同（冲突），则截断从该 index 开始的
     *       所有本地条目，然后追加 Leader 的条目</li>
     *   <li>若该 index 超出本地日志末尾，直接追加</li>
     * </ol>
     *
     * <p>截断的必要性：若 Follower 在旧 Leader 任期内写入了一些条目，
     * 新 Leader 可能在相同 index 处有不同 term 的条目，必须截断 Follower 的冲突条目，
     * 确保所有节点最终持有相同的日志序列。
     *
     * <p>Raft 论文引用：§5.3 — 如果现有条目与新条目冲突（相同 index 但不同 term），
     * 删除现有条目及其之后的所有条目，并追加新条目。
     *
     * @param prevLogIndex AppendEntries 请求中的 prevLogIndex（当前未直接使用，保留语义清晰）
     * @param entries      Leader 发来的日志条目列表，可能为空（心跳）
     */
    public void appendFromLeader(long prevLogIndex, List<LogEntry> entries) {
        if (entries == null || entries.isEmpty()) return;
        // 找到第一个冲突条目并截断
        for (LogEntry entry : entries) {
            long idx = entry.getIndex();
            if (idx <= getLastIndex()) {
                long localTerm = storage.getTerm(idx);
                if (localTerm != entry.getTerm()) {
                    // 发现冲突：本地 idx 处的 term 与 Leader 不同
                    // 截断从 idx 开始的所有本地条目（包括 idx 本身）
                    storage.truncateFrom(idx);
                    break;
                }
                // term 相同：此条目已存在且一致，继续检查下一条
            }
        }
        // 只追加本地还没有的条目（index > 当前 lastIndex 的条目）
        List<LogEntry> toAppend = new ArrayList<>();
        for (LogEntry entry : entries) {
            if (entry.getIndex() > getLastIndex()) {
                toAppend.add(entry);
            }
        }
        if (!toAppend.isEmpty()) {
            storage.appendEntries(toAppend);
        }
    }

    /** 获取当前已提交的最高日志 index */
    public long getCommitted() { return committed; }

    /**
     * 更新已提交的最高日志 index（commitIndex 只能单调递增）。
     *
     * <p>此方法在 Leader 的 {@code advanceCommitIndex()} 和 Follower 的
     * {@code handleAppendEntries()} 中调用，更新本地 commitIndex。
     *
     * @param committed 新的 commitIndex，若小于等于当前值则忽略
     */
    public void setCommitted(long committed) {
        if (committed > this.committed) {
            this.committed = committed;
        }
    }

    /** 获取当前已应用到状态机的最高日志 index */
    public long getApplied() { return applied; }

    /**
     * 获取待应用的日志条目（committed 但尚未 applied 的条目）。
     *
     * <p>返回 (applied, committed] 范围内的所有条目，供 {@code applyCommittedEntries()} 调用。
     * 若 applied >= committed，说明所有已提交的条目都已应用，返回空列表。
     *
     * @return 待应用的日志条目列表，按 index 升序排列
     */
    public List<LogEntry> nextEntriesToApply() {
        if (applied >= committed) return Collections.emptyList();
        // 查询 (applied, committed] 范围，即 [applied+1, committed+1) 区间
        return storage.getEntries(applied + 1, committed + 1);
    }

    /**
     * 推进 applied index（标记已应用到状态机的进度）。
     *
     * <p>每次 {@code stateMachine.apply(entry)} 调用后更新，确保不会重复 apply。
     * 快照安装后也会调用此方法，将 applied 直接跳转到快照的 lastIncludedIndex。
     *
     * @param index 最新已应用的日志 index
     */
    public void advanceApplied(long index) {
        this.applied = index;
    }

    /**
     * 判断 Candidate 的日志是否至少和本节点一样新（选举投票条件）。
     *
     * <p>Raft 通过比较日志新旧来保证只有拥有最新日志的节点才能成为 Leader，
     * 从而确保已提交的日志不会丢失（Leader Completeness Property）。
     *
     * <p>日志新旧比较规则（Raft 论文 §5.4.1）：
     * <ol>
     *   <li>首先比较最后一条日志的 term：term 较大的日志更新</li>
     *   <li>若 term 相同，则比较 index：index 较大的日志更新</li>
     * </ol>
     *
     * <p>Raft 论文引用：§5.4.1 — Raft 通过比较两个节点日志中最后一条条目的 index 和 term
     * 来决定哪个日志更新。如果日志末尾的 term 不同，则 term 更大的日志更新；
     * 如果日志末尾的 term 相同，则较长的日志更新。
     *
     * @param candidateLastIndex Candidate 日志中最后一条条目的 index（VoteRequest.lastLogIndex）
     * @param candidateLastTerm  Candidate 日志中最后一条条目的 term（VoteRequest.lastLogTerm）
     * @return true 表示 Candidate 的日志至少和本节点一样新，可以投票；false 表示拒绝投票
     */
    public boolean isUpToDate(long candidateLastIndex, long candidateLastTerm) {
        long myLastTerm = getLastTerm();
        long myLastIndex = getLastIndex();
        if (candidateLastTerm != myLastTerm) {
            // term 不同：term 更大的日志更新（优先比较 term）
            return candidateLastTerm > myLastTerm;
        }
        // term 相同：index 更大（日志更长）的更新
        return candidateLastIndex >= myLastIndex;
    }
}
