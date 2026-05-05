package com.github.etcdjava.kvstore;

// 事务中的单个操作
public class TxnOp {
    public enum OpType { PUT, GET, DELETE }

    private OpType type;
    private String key;
    private String value;
    private String leaseId;

    public TxnOp() {}

    public OpType getType() { return type; }
    public void setType(OpType type) { this.type = type; }
    public String getKey() { return key; }
    public void setKey(String key) { this.key = key; }
    public String getValue() { return value; }
    public void setValue(String value) { this.value = value; }
    public String getLeaseId() { return leaseId; }
    public void setLeaseId(String leaseId) { this.leaseId = leaseId; }
}
