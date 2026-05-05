package com.github.etcdjava.kvstore;

public class KeyValue {
    private String key;
    private String value;
    private long revision;
    private long createRevision;
    private long modRevision;
    private String leaseId;

    public KeyValue() {}

    public KeyValue(String key, String value, long revision, long createRevision,
                    long modRevision, String leaseId) {
        this.key = key;
        this.value = value;
        this.revision = revision;
        this.createRevision = createRevision;
        this.modRevision = modRevision;
        this.leaseId = leaseId;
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
}
