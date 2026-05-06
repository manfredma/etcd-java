package com.github.etcdjava.storage;

/**
 * WAL（Write-Ahead Log）文件中的单条记录，是 WAL 的最小序列化单元。
 *
 * <p>WAL 文件中混合存储两种类型的记录：
 * <ul>
 *   <li>{@link EntryType#NORMAL}：普通日志条目，对应一条 Raft 日志（LogEntry）。</li>
 *   <li>{@link EntryType#STATE}：硬状态记录，对应一次 HardState 的持久化。</li>
 * </ul>
 * 这种设计使 WAL 成为单一追加写文件，避免了多文件的同步问题。
 *
 * <p>序列化格式：WalRecord 以 JSON 格式序列化后作为 payload，外层由 {@link FileStorage}
 * 包装为 {@code [4字节 length][4字节 CRC32][N字节 JSON payload]} 的二进制帧。
 * CRC32 校验用于检测 WAL 尾部因进程崩溃导致的不完整写入。
 *
 * <p>对应真实 etcd：真实 etcd 的 WAL 使用 protobuf 序列化的 {@code walpb.Record}
 * （位于 {@code etcd/server/storage/wal/walpb/record.proto}），字段语义对应。
 * 本实现使用 JSON 格式，牺牲了性能但提高了可读性，适合教学目的。
 *
 * <p>线程模型：WalRecord 仅由 FileStorage 的 synchronized 方法创建和读取，无并发问题。
 * 包访问权限（package-private）防止外部直接操作 WAL 格式。
 */
class WalRecord {
    /** 记录类型：NORMAL 表示日志条目，STATE 表示硬状态 */
    private EntryType type;
    /** 当 type=NORMAL 时有值，存储一条 Raft 日志条目 */
    private LogEntry entry;      // type=NORMAL 时有值
    /** 当 type=STATE 时有值，存储一次硬状态快照 */
    private HardState state;     // type=STATE 时有值

    /** Jackson 反序列化所需的无参构造器 */
    WalRecord() {}

    /**
     * 创建一条日志条目类型的 WAL 记录。
     *
     * @param entry 要持久化的日志条目，不得为 null
     * @return 包装了日志条目的 WalRecord
     */
    static WalRecord ofEntry(LogEntry entry) {
        WalRecord r = new WalRecord();
        r.type = EntryType.NORMAL;
        r.entry = entry;
        return r;
    }

    /**
     * 创建一条硬状态类型的 WAL 记录。
     *
     * @param state 要持久化的硬状态，不得为 null
     * @return 包装了硬状态的 WalRecord
     */
    static WalRecord ofState(HardState state) {
        WalRecord r = new WalRecord();
        r.type = EntryType.STATE;
        r.state = state;
        return r;
    }

    public EntryType getType() { return type; }
    public void setType(EntryType type) { this.type = type; }
    public LogEntry getEntry() { return entry; }
    public void setEntry(LogEntry entry) { this.entry = entry; }
    public HardState getState() { return state; }
    public void setState(HardState state) { this.state = state; }
}
