package com.github.etcdjava.storage;

/**
 * Raft 日志中的单条记录，是 Raft 共识的基本单元。
 *
 * <p>每条日志条目包含三个核心字段：{@code index}（全局单调递增的位置编号）、
 * {@code term}（写入时的 Leader 任期号）和 {@code data}（应用层命令的序列化字节）。
 * index 和 term 共同唯一标识一条日志条目，是 Raft 日志匹配属性（Log Matching Property）的基础。
 *
 * <p>日志类型由 {@code type} 字段区分：{@link EntryType#NORMAL} 表示来自客户端的普通命令；
 * 未来可扩展为配置变更（ConfChange）等特殊类型。
 *
 * <p>对应真实 etcd：真实 etcd 使用 protobuf 定义的 {@code raftpb.Entry} 结构（位于
 * {@code etcd/api/raftpb/raft.proto}）。本实现使用 Jackson JSON 序列化，
 * 字段语义完全对应，但不兼容 etcd 的二进制格式。
 *
 * <p>线程模型：LogEntry 是不可变的值对象（创建后字段不再修改），可安全跨线程传递。
 * Jackson 反序列化需要无参构造器，因此保留了 setter 方法，但调用方不应在构造后修改字段。
 */
public class LogEntry {
    /** 日志的全局位置编号，从 1 开始单调递增，由 Leader 分配 */
    private long index;
    /** 写入本条日志时 Leader 的任期号，用于检测过期的 Leader 和日志一致性校验 */
    private long term;
    /**
     * 日志类型：NORMAL 表示普通客户端命令，STATE 类型仅用于 WAL 中的硬状态记录
     * （不会出现在 Raft 日志本身中）
     */
    private EntryType type;
    /** 应用层命令的序列化字节，对 Raft 层不透明；KVStore 层将其反序列化为 KVCommand */
    private byte[] data;

    /** Jackson 反序列化所需的无参构造器 */
    public LogEntry() {}

    /**
     * 创建一条日志条目。
     *
     * @param index 日志 index，必须大于 0
     * @param term  写入时的 Leader term，必须大于 0
     * @param type  日志类型
     * @param data  应用层命令字节，可为 null（如心跳条目）
     */
    public LogEntry(long index, long term, EntryType type, byte[] data) {
        this.index = index;
        this.term = term;
        this.type = type;
        this.data = data;
    }

    public long getIndex() { return index; }
    public void setIndex(long index) { this.index = index; }
    public long getTerm() { return term; }
    public void setTerm(long term) { this.term = term; }
    public EntryType getType() { return type; }
    public void setType(EntryType type) { this.type = type; }
    public byte[] getData() { return data; }
    public void setData(byte[] data) { this.data = data; }
}
