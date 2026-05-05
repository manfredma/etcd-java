package com.github.etcdjava.raft.message;

public class VoteResponse {
    private long term;
    private boolean granted;

    public VoteResponse() {}

    public VoteResponse(long term, boolean granted) {
        this.term = term;
        this.granted = granted;
    }

    public long getTerm() { return term; }
    public void setTerm(long term) { this.term = term; }
    public boolean isGranted() { return granted; }
    public void setGranted(boolean granted) { this.granted = granted; }
}
