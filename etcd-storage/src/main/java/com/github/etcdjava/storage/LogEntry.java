package com.github.etcdjava.storage;

public class LogEntry {
    private long index;
    private long term;
    private EntryType type;
    private byte[] data;

    public LogEntry() {}

    public LogEntry(long index, long term, EntryType type, byte[] data) {
        this.index = index;
        this.term = term;
        this.type = type;
        this.data = data;
    }

    public long getIndex() { return index; }
    public void setIndex(long index) { this.index = index; }
    public long getTerm() { return term; }
    public void setTerm(long term) { this.term = term; }
    public EntryType getType() { return type; }
    public void setType(EntryType type) { this.type = type; }
    public byte[] getData() { return data; }
    public void setData(byte[] data) { this.data = data; }
}
