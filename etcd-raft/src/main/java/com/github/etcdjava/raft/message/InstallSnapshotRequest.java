package com.github.etcdjava.raft.message;

public class InstallSnapshotRequest {
    private long term;
    private String leaderId;
    private long lastIncludedIndex;
    private long lastIncludedTerm;
    private byte[] data;

    public InstallSnapshotRequest() {}

    public long getTerm() { return term; }
    public void setTerm(long term) { this.term = term; }
    public String getLeaderId() { return leaderId; }
    public void setLeaderId(String leaderId) { this.leaderId = leaderId; }
    public long getLastIncludedIndex() { return lastIncludedIndex; }
    public void setLastIncludedIndex(long lastIncludedIndex) { this.lastIncludedIndex = lastIncludedIndex; }
    public long getLastIncludedTerm() { return lastIncludedTerm; }
    public void setLastIncludedTerm(long lastIncludedTerm) { this.lastIncludedTerm = lastIncludedTerm; }
    public byte[] getData() { return data; }
    public void setData(byte[] data) { this.data = data; }
}
