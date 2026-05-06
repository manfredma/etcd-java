package com.github.etcdjava.storage;

/**
 * Raft 快照（Snapshot），包含状态机在某个日志 index 处的完整状态序列化数据。
 *
 * <p>快照是 Raft 日志压缩（Log Compaction）的核心机制。随着日志不断增长，节点需要定期
 * 将已 apply 的日志压缩为快照，以释放磁盘空间并加速新节点的数据同步。快照记录了
 * lastIncludedIndex 和 lastIncludedTerm，使节点在加载快照后能正确处理后续的
 * AppendEntries 一致性检查。
 *
 * <p>快照由两部分组成：
 * <ul>
 *   <li>{@link SnapshotMeta}：元数据，包含 lastIncludedIndex 和 lastIncludedTerm。
 *       Leader 在发送 InstallSnapshot RPC 时将元数据和数据一起发送给落后的 Follower。</li>
 *   <li>{@code data}：状态机的序列化字节。对于 KVStore，这是所有当前有效 KV 对的 JSON 快照。</li>
 * </ul>
 *
 * <p>对应真实 etcd：真实 etcd 的快照由 {@code etcd/server/storage/backend} 的 BoltDB
 * 数据库文件承担，通过 {@code raftpb.Snapshot} 在节点间传输。本实现将快照序列化为
 * JSON 字节数组，存储在 {@code snapshot/snapshot.data} 文件中，语义相同但格式不同。
 *
 * <p>线程模型：Snapshot 是不可变值对象，创建后字段不再修改，可安全跨线程传递。
 */
public class Snapshot {
    /**
     * 快照元数据：记录此快照对应的最后一条日志的 index 和 term。
     * 这两个值在快照加载后替代被截断的日志，用于后续 AppendEntries 的一致性检查。
     */
    private SnapshotMeta meta;
    /**
     * 状态机的序列化数据（KV 状态机的全量 JSON 快照）。
     * 对 Raft 层不透明，由 StateMachine.applySnapshot() 负责解析和恢复。
     */
    private byte[] data;  // KV 状态机序列化数据

    /** Jackson 反序列化所需的无参构造器 */
    public Snapshot() {}

    /**
     * 创建一个快照对象。
     *
     * @param meta 快照元数据，不得为 null
     * @param data 状态机序列化数据，可为空字节数组但不得为 null
     */
    public Snapshot(SnapshotMeta meta, byte[] data) {
        this.meta = meta;
        this.data = data;
    }

    /**
     * 判断快照是否为空（即不存在有效快照）。
     *
     * <p>首次启动且无持久化快照时，返回 true。此时 lastIncludedIndex=0，
     * 表示日志从 index=1 开始，无需从快照恢复状态机。
     *
     * @return 若 meta 为 null 或 lastIncludedIndex 为 0，则返回 true
     */
    public boolean isEmpty() {
        return meta == null || (meta.getLastIncludedIndex() == 0);
    }

    public SnapshotMeta getMeta() { return meta; }
    public void setMeta(SnapshotMeta meta) { this.meta = meta; }
    public byte[] getData() { return data; }
    public void setData(byte[] data) { this.data = data; }
}
