package com.github.etcdjava.raft;

import com.github.etcdjava.storage.LogEntry;
import com.github.etcdjava.storage.Storage;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/**
 * 管理 Raft 日志的提交和应用逻辑。
 * committed：已被多数派确认的日志 index
 * applied：已应用到状态机的日志 index
 */
public class RaftLog {

    private final Storage storage;
    private long committed;
    private long applied;

    public RaftLog(Storage storage) {
        this.storage = storage;
        this.committed = storage.loadHardState().getCommitIndex();
        // applied 从快照位置开始，重启后会重放快照之后到 commitIndex 的所有日志
        this.applied = storage.loadSnapshot().getMeta().getLastIncludedIndex();
    }

    public long getLastIndex() {
        return storage.getLastIndex();
    }

    public long getLastTerm() {
        long lastIndex = getLastIndex();
        if (lastIndex == 0) return 0;
        return storage.getTerm(lastIndex);
    }

    public long getTerm(long index) {
        return storage.getTerm(index);
    }

    public void append(List<LogEntry> entries) {
        storage.appendEntries(entries);
    }

    public List<LogEntry> getEntries(long fromIndex, long toIndex) {
        return storage.getEntries(fromIndex, toIndex);
    }

    /**
     * 检查 prevLogIndex 和 prevLogTerm 是否与本地日志匹配
     */
    public boolean matchLog(long prevLogIndex, long prevLogTerm) {
        if (prevLogIndex == 0) return true;
        long lastIndex = getLastIndex();
        if (prevLogIndex > lastIndex) return false;
        return storage.getTerm(prevLogIndex) == prevLogTerm;
    }

    /**
     * 追加来自 Leader 的日志，处理冲突（截断不一致的尾部）
     */
    public void appendFromLeader(long prevLogIndex, List<LogEntry> entries) {
        if (entries == null || entries.isEmpty()) return;
        // 找到第一个冲突条目
        for (LogEntry entry : entries) {
            long idx = entry.getIndex();
            if (idx <= getLastIndex()) {
                long localTerm = storage.getTerm(idx);
                if (localTerm != entry.getTerm()) {
                    // 冲突：截断从 idx 开始的所有条目
                    storage.truncateFrom(idx);
                    break;
                }
            }
        }
        // 只追加本地没有的条目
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

    public long getCommitted() { return committed; }

    public void setCommitted(long committed) {
        if (committed > this.committed) {
            this.committed = committed;
        }
    }

    public long getApplied() { return applied; }

    /**
     * 返回待应用的日志条目（committed 但还未 applied）
     */
    public List<LogEntry> nextEntriesToApply() {
        if (applied >= committed) return Collections.emptyList();
        return storage.getEntries(applied + 1, committed + 1);
    }

    public void advanceApplied(long index) {
        this.applied = index;
    }

    /**
     * 判断 candidate 的日志是否至少和本节点一样新（Raft 选举条件）
     */
    public boolean isUpToDate(long candidateLastIndex, long candidateLastTerm) {
        long myLastTerm = getLastTerm();
        long myLastIndex = getLastIndex();
        if (candidateLastTerm != myLastTerm) {
            return candidateLastTerm > myLastTerm;
        }
        return candidateLastIndex >= myLastIndex;
    }
}
