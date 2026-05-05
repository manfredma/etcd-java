package com.github.etcdjava.storage;

public class HardState {
    private long currentTerm;
    private String votedFor;  // 投票给的节点 ID，未投票时为 null
    private long commitIndex;

    public HardState() {}

    public HardState(long currentTerm, String votedFor, long commitIndex) {
        this.currentTerm = currentTerm;
        this.votedFor = votedFor;
        this.commitIndex = commitIndex;
    }

    public long getCurrentTerm() { return currentTerm; }
    public void setCurrentTerm(long currentTerm) { this.currentTerm = currentTerm; }
    public String getVotedFor() { return votedFor; }
    public void setVotedFor(String votedFor) { this.votedFor = votedFor; }
    public long getCommitIndex() { return commitIndex; }
    public void setCommitIndex(long commitIndex) { this.commitIndex = commitIndex; }
}
