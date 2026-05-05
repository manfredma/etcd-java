package com.github.etcdjava.raft;

import java.util.Map;

public class RaftConfig {
    private String nodeId;
    /** 节点 ID → HTTP 地址，例如 "node-1" → "http://localhost:2379" */
    private Map<String, String> peers;
    private int electionTimeoutMinMs;
    private int electionTimeoutMaxMs;
    private int heartbeatIntervalMs;
    /** WAL 条目超过此阈值触发快照 */
    private int snapshotThreshold;

    public RaftConfig() {}

    public RaftConfig(String nodeId, Map<String, String> peers,
                      int electionTimeoutMinMs, int electionTimeoutMaxMs,
                      int heartbeatIntervalMs, int snapshotThreshold) {
        this.nodeId = nodeId;
        this.peers = peers;
        this.electionTimeoutMinMs = electionTimeoutMinMs;
        this.electionTimeoutMaxMs = electionTimeoutMaxMs;
        this.heartbeatIntervalMs = heartbeatIntervalMs;
        this.snapshotThreshold = snapshotThreshold;
    }

    public String getNodeId() { return nodeId; }
    public void setNodeId(String nodeId) { this.nodeId = nodeId; }
    public Map<String, String> getPeers() { return peers; }
    public void setPeers(Map<String, String> peers) { this.peers = peers; }
    public int getElectionTimeoutMinMs() { return electionTimeoutMinMs; }
    public void setElectionTimeoutMinMs(int v) { this.electionTimeoutMinMs = v; }
    public int getElectionTimeoutMaxMs() { return electionTimeoutMaxMs; }
    public void setElectionTimeoutMaxMs(int v) { this.electionTimeoutMaxMs = v; }
    public int getHeartbeatIntervalMs() { return heartbeatIntervalMs; }
    public void setHeartbeatIntervalMs(int v) { this.heartbeatIntervalMs = v; }
    public int getSnapshotThreshold() { return snapshotThreshold; }
    public void setSnapshotThreshold(int v) { this.snapshotThreshold = v; }
}
