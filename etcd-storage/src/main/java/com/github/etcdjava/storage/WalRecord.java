package com.github.etcdjava.storage;

// WAL 文件中的一条记录，序列化为 JSON 后写入
class WalRecord {
    private EntryType type;
    private LogEntry entry;      // type=NORMAL 时有值
    private HardState state;     // type=STATE 时有值

    WalRecord() {}

    static WalRecord ofEntry(LogEntry entry) {
        WalRecord r = new WalRecord();
        r.type = EntryType.NORMAL;
        r.entry = entry;
        return r;
    }

    static WalRecord ofState(HardState state) {
        WalRecord r = new WalRecord();
        r.type = EntryType.STATE;
        r.state = state;
        return r;
    }

    EntryType getType() { return type; }
    void setType(EntryType type) { this.type = type; }
    LogEntry getEntry() { return entry; }
    void setEntry(LogEntry entry) { this.entry = entry; }
    HardState getState() { return state; }
    void setState(HardState state) { this.state = state; }
}
