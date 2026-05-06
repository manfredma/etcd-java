package com.github.etcdjava.kvstore;

public class KeyValue {
    private String key;
    private String value;
    private long revision;
    private long createRevision;
    private long modRevision;
    private String leaseId;
    private long version;  // key 从创建以来被修改的次数（etcd 语义，从 1 开始）

    public KeyValue() {}

    public KeyValue(String key, String value, long revision, long createRevision,
                    long modRevision, String leaseId) {
        this.key = key;
        this.value = value;
        this.revision = revision;
        this.createRevision = createRevision;
        this.modRevision = modRevision;
        this.leaseId = leaseId;
        this.version = 0;
    }

    public KeyValue(String key, String value, long revision, long createRevision,
                    long modRevision, String leaseId, long version) {
        this.key = key;
        this.value = value;
        this.revision = revision;
        this.createRevision = createRevision;
        this.modRevision = modRevision;
        this.leaseId = leaseId;
        this.version = version;
    }

    public String getKey() { return key; }
    public void setKey(String key) { this.key = key; }
    public String getValue() { return value; }
    public void setValue(String value) { this.value = value; }
    public long getRevision() { return revision; }
    public void setRevision(long revision) { this.revision = revision; }
    public long getCreateRevision() { return createRevision; }
    public void setCreateRevision(long createRevision) { this.createRevision = createRevision; }
    public long getModRevision() { return modRevision; }
    public void setModRevision(long modRevision) { this.modRevision = modRevision; }
    public String getLeaseId() { return leaseId; }
    public void setLeaseId(String leaseId) { this.leaseId = leaseId; }
    public long getVersion() { return version; }
    public void setVersion(long version) { this.version = version; }
}
