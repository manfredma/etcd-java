package com.github.etcdjava.storage;

public class Snapshot {
    private SnapshotMeta meta;
    private byte[] data;  // KV 状态机序列化数据

    public Snapshot() {}

    public Snapshot(SnapshotMeta meta, byte[] data) {
        this.meta = meta;
        this.data = data;
    }

    public boolean isEmpty() {
        return meta == null || (meta.getLastIncludedIndex() == 0);
    }

    public SnapshotMeta getMeta() { return meta; }
    public void setMeta(SnapshotMeta meta) { this.meta = meta; }
    public byte[] getData() { return data; }
    public void setData(byte[] data) { this.data = data; }
}
