package com.github.etcdjava.raft;

import java.util.Map;

/**
 * Raft 节点的静态配置，封装节点身份、集群拓扑和各项超时参数。
 *
 * <p>配置对象在节点启动时创建，运行期间不可变（无修改方法被调用）。
 * 所有时间参数均以毫秒为单位，遵循 Raft 论文对超时关系的约束：
 * broadcastTime (心跳间隔) ≪ electionTimeout ≪ MTBF（平均故障间隔）
 * 典型值：heartbeatInterval=50ms, electionTimeout=150~300ms。
 *
 * <p>对应真实 etcd：真实 etcd 的配置位于 {@code embed.Config} 和 {@code etcdserver.ServerConfig}，
 * 通过命令行参数或 YAML 文件配置。本实现简化为单一配置对象，适合嵌入式使用。
 *
 * <p>线程模型：配置对象在构造后只读，可安全跨线程访问，无需同步。
 */
public class RaftConfig {
    /**
     * 本节点的唯一标识符，用于 VoteRequest.candidateId、AppendEntries.leaderId 等字段。
     * 在 peers 映射中必须有对应的 HTTP 地址条目（或不存在，表示本节点不接收外部 RPC）。
     */
    private String nodeId;

    /**
     * 集群所有节点的 ID 到 HTTP 地址的映射，例如 "node-1" → "http://localhost:2379"。
     * 包含本节点自身，因此集群总节点数 = peers.size()，quorum = peers.size() / 2 + 1。
     * Leader 遍历此 map（排除自身）向所有 Follower 发送 RPC。
     */
    private Map<String, String> peers;

    /**
     * 选举超时的最小值（毫秒）。
     * Follower 在 [electionTimeoutMinMs, electionTimeoutMaxMs) 范围内随机选取超时时间，
     * 随机化是避免多个节点同时发起选举（选票分裂）的关键机制。
     * Raft 论文引用：§5.2 — 使用随机选举超时来确保选票分裂很少发生。
     */
    private int electionTimeoutMinMs;

    /**
     * 选举超时的最大值（毫秒）。
     * 必须大于 electionTimeoutMinMs，建议范围为 [150ms, 300ms]。
     */
    private int electionTimeoutMaxMs;

    /**
     * 心跳间隔（毫秒）。
     * Leader 以此频率向所有 Follower 发送 AppendEntries（可携带日志或为空心跳）。
     * 必须远小于 electionTimeoutMinMs，确保 Follower 在选举超时前收到心跳。
     * 典型值：50ms（electionTimeout 的 1/3 以内）。
     */
    private int heartbeatIntervalMs;

    /**
     * 触发快照的日志条目数阈值。
     * 当 (appliedIndex - snapshotIndex) >= snapshotThreshold 时，自动触发快照。
     * 设为 0 或负数表示禁用自动快照。
     * Raft 论文引用：§7 — 每个节点独立决定何时进行日志压缩（快照）。
     */
    private int snapshotThreshold;

    /** 无参构造器，供 Jackson 或手动创建使用 */
    public RaftConfig() {}

    /**
     * 创建完整配置。
     *
     * @param nodeId                本节点 ID
     * @param peers                 集群节点 ID 到 HTTP 地址的映射（含本节点）
     * @param electionTimeoutMinMs  选举超时最小值（毫秒），建议 150
     * @param electionTimeoutMaxMs  选举超时最大值（毫秒），建议 300
     * @param heartbeatIntervalMs   心跳间隔（毫秒），建议 50
     * @param snapshotThreshold     自动快照阈值（日志条目数），0 表示禁用
     */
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
