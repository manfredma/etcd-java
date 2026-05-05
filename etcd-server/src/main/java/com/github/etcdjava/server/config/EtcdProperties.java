package com.github.etcdjava.server.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.*;

@Component
@ConfigurationProperties(prefix = "etcd")
public class EtcdProperties {
    private String nodeId = "node-1";
    /** 格式：node-1:http://localhost:2379,node-2:http://localhost:2380 */
    private String peers = "node-1:http://localhost:2379";
    private String dataDir = "./data";
    private int electionTimeoutMin = 150;
    private int electionTimeoutMax = 300;
    private int heartbeatInterval = 50;
    private int snapshotThreshold = 10000;

    public Map<String, String> parsePeers() {
        Map<String, String> map = new LinkedHashMap<>();
        for (String part : peers.split(",")) {
            String[] kv = part.trim().split(":", 2);
            if (kv.length == 2) map.put(kv[0].trim(), kv[1].trim());
        }
        return map;
    }

    public String getNodeId() { return nodeId; }
    public void setNodeId(String nodeId) { this.nodeId = nodeId; }
    public String getPeers() { return peers; }
    public void setPeers(String peers) { this.peers = peers; }
    public String getDataDir() { return dataDir; }
    public void setDataDir(String dataDir) { this.dataDir = dataDir; }
    public int getElectionTimeoutMin() { return electionTimeoutMin; }
    public void setElectionTimeoutMin(int v) { this.electionTimeoutMin = v; }
    public int getElectionTimeoutMax() { return electionTimeoutMax; }
    public void setElectionTimeoutMax(int v) { this.electionTimeoutMax = v; }
    public int getHeartbeatInterval() { return heartbeatInterval; }
    public void setHeartbeatInterval(int v) { this.heartbeatInterval = v; }
    public int getSnapshotThreshold() { return snapshotThreshold; }
    public void setSnapshotThreshold(int v) { this.snapshotThreshold = v; }
}
