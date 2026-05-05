package com.github.etcdjava.storage;

import java.util.List;

public interface Storage {

    /**
     * 追加日志条目到 WAL
     */
    void appendEntries(List<LogEntry> entries);

    /**
     * 查询 [fromIndex, toIndex) 范围内的日志条目（左闭右开）
     */
    List<LogEntry> getEntries(long fromIndex, long toIndex);

    /**
     * 获取最后一条日志的 index，无日志时返回快照的 lastIncludedIndex
     */
    long getLastIndex();

    /**
     * 获取指定 index 对应的 term，index 在快照范围内时返回 lastIncludedTerm
     */
    long getTerm(long index);

    /**
     * 持久化 Raft 硬状态（currentTerm + votedFor + commitIndex）
     */
    void saveHardState(HardState state);

    /**
     * 加载 Raft 硬状态，首次启动时返回初始状态（term=0, votedFor=null, commitIndex=0）
     */
    HardState loadHardState();

    /**
     * 保存快照，同时截断快照之前的 WAL 日志
     */
    void saveSnapshot(Snapshot snapshot);

    /**
     * 加载最新快照，无快照时返回 isEmpty()=true 的 Snapshot
     */
    Snapshot loadSnapshot();

    /**
     * 截断 index 之后（含）的所有日志条目（用于日志回滚）
     */
    void truncateFrom(long index);
}
