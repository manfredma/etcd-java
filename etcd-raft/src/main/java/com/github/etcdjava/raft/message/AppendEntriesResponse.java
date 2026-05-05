package com.github.etcdjava.raft.message;

public class AppendEntriesResponse {
    private long term;
    private boolean success;
    private long matchIndex;  // 成功时告知 leader 当前 follower 的匹配位置

    public AppendEntriesResponse() {}

    public AppendEntriesResponse(long term, boolean success, long matchIndex) {
        this.term = term;
        this.success = success;
        this.matchIndex = matchIndex;
    }

    public long getTerm() { return term; }
    public void setTerm(long term) { this.term = term; }
    public boolean isSuccess() { return success; }
    public void setSuccess(boolean success) { this.success = success; }
    public long getMatchIndex() { return matchIndex; }
    public void setMatchIndex(long matchIndex) { this.matchIndex = matchIndex; }
}
