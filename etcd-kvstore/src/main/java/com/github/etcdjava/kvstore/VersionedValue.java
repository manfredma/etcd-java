package com.github.etcdjava.kvstore;

public class VersionedValue {
    private long revision;
    private String value;
    private boolean deleted;

    public VersionedValue() {}

    public VersionedValue(long revision, String value, boolean deleted) {
        this.revision = revision;
        this.value = value;
        this.deleted = deleted;
    }

    public long getRevision() { return revision; }
    public void setRevision(long revision) { this.revision = revision; }
    public String getValue() { return value; }
    public void setValue(String value) { this.value = value; }
    public boolean isDeleted() { return deleted; }
    public void setDeleted(boolean deleted) { this.deleted = deleted; }
}
