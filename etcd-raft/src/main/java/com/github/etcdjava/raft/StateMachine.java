package com.github.etcdjava.raft;

import com.github.etcdjava.storage.LogEntry;

public interface StateMachine {
    /** Raft 提交日志后调用，将命令应用到状态机 */
    void apply(LogEntry entry);

    /** 获取当前状态机的全量快照数据（序列化为字节数组） */
    byte[] takeSnapshot();

    /** 用快照数据恢复状态机 */
    void applySnapshot(byte[] snapshotData);
}
