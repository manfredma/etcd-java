package com.github.etcdjava.raft.message;

import com.github.etcdjava.storage.LogEntry;
import java.util.List;

public class AppendEntriesRequest {
    private long term;
    private String leaderId;
    private long prevLogIndex;
    private long prevLogTerm;
    private List<LogEntry> entries;  // 空列表表示心跳
    private long leaderCommit;

    public AppendEntriesRequest() {}

    public long getTerm() { return term; }
    public void setTerm(long term) { this.term = term; }
    public String getLeaderId() { return leaderId; }
    public void setLeaderId(String leaderId) { this.leaderId = leaderId; }
    public long getPrevLogIndex() { return prevLogIndex; }
    public void setPrevLogIndex(long prevLogIndex) { this.prevLogIndex = prevLogIndex; }
    public long getPrevLogTerm() { return prevLogTerm; }
    public void setPrevLogTerm(long prevLogTerm) { this.prevLogTerm = prevLogTerm; }
    public List<LogEntry> getEntries() { return entries; }
    public void setEntries(List<LogEntry> entries) { this.entries = entries; }
    public long getLeaderCommit() { return leaderCommit; }
    public void setLeaderCommit(long leaderCommit) { this.leaderCommit = leaderCommit; }
}
