package com.github.etcdjava.raft.message;

public class InstallSnapshotResponse {
    private long term;

    public InstallSnapshotResponse() {}

    public InstallSnapshotResponse(long term) {
        this.term = term;
    }

    public long getTerm() { return term; }
    public void setTerm(long term) { this.term = term; }
}
