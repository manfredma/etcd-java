package com.github.etcdjava.storage;

public enum EntryType {
    NORMAL,   // 普通日志条目
    STATE,    // Raft 硬状态
    CONFIG    // 集群配置变更
}
