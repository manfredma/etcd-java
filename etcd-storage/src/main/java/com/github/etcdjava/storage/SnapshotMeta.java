package com.github.etcdjava.storage;

public class SnapshotMeta {
    private long lastIncludedIndex;
    private long lastIncludedTerm;

    public SnapshotMeta() {}

    public SnapshotMeta(long lastIncludedIndex, long lastIncludedTerm) {
        this.lastIncludedIndex = lastIncludedIndex;
        this.lastIncludedTerm = lastIncludedTerm;
    }

    public long getLastIncludedIndex() { return lastIncludedIndex; }
    public void setLastIncludedIndex(long lastIncludedIndex) { this.lastIncludedIndex = lastIncludedIndex; }
    public long getLastIncludedTerm() { return lastIncludedTerm; }
    public void setLastIncludedTerm(long lastIncludedTerm) { this.lastIncludedTerm = lastIncludedTerm; }
}
