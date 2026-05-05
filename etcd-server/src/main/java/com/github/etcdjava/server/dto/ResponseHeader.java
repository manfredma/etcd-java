package com.github.etcdjava.server.dto;

public class ResponseHeader {
    private String clusterId;
    private String memberId;
    private long revision;
    private long raftTerm;

    public ResponseHeader() {}

    public ResponseHeader(String clusterId, String memberId, long revision, long raftTerm) {
        this.clusterId = clusterId;
        this.memberId = memberId;
        this.revision = revision;
        this.raftTerm = raftTerm;
    }

    public String getClusterId() { return clusterId; }
    public void setClusterId(String clusterId) { this.clusterId = clusterId; }
    public String getMemberId() { return memberId; }
    public void setMemberId(String memberId) { this.memberId = memberId; }
    public long getRevision() { return revision; }
    public void setRevision(long revision) { this.revision = revision; }
    public long getRaftTerm() { return raftTerm; }
    public void setRaftTerm(long raftTerm) { this.raftTerm = raftTerm; }
}
