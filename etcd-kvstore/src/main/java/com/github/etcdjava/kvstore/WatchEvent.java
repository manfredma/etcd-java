package com.github.etcdjava.kvstore;

public class WatchEvent {
    private WatchEventType type;
    private KeyValue kv;       // 当前值（DELETE 时 value 为 null）
    private KeyValue prevKv;   // 变更前的值（可为 null）

    public WatchEvent() {}

    public WatchEvent(WatchEventType type, KeyValue kv, KeyValue prevKv) {
        this.type = type;
        this.kv = kv;
        this.prevKv = prevKv;
    }

    public WatchEventType getType() { return type; }
    public void setType(WatchEventType type) { this.type = type; }
    public KeyValue getKv() { return kv; }
    public void setKv(KeyValue kv) { this.kv = kv; }
    public KeyValue getPrevKv() { return prevKv; }
    public void setPrevKv(KeyValue prevKv) { this.prevKv = prevKv; }
}
