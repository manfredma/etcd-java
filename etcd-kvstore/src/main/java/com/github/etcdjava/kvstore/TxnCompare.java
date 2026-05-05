package com.github.etcdjava.kvstore;

// Compare 条件：比较 key 的某个字段
public class TxnCompare {
    public enum Field { VALUE, VERSION, CREATE_REVISION, MOD_REVISION }
    public enum Op { EQUAL, NOT_EQUAL, LESS, GREATER }

    private String key;
    private Field field;
    private Op op;
    private String value;  // field=VALUE 时使用
    private long version;  // field=VERSION/CREATE_REVISION/MOD_REVISION 时使用

    public TxnCompare() {}

    public String getKey() { return key; }
    public void setKey(String key) { this.key = key; }
    public Field getField() { return field; }
    public void setField(Field field) { this.field = field; }
    public Op getOp() { return op; }
    public void setOp(Op op) { this.op = op; }
    public String getValue() { return value; }
    public void setValue(String value) { this.value = value; }
    public long getVersion() { return version; }
    public void setVersion(long version) { this.version = version; }
}
