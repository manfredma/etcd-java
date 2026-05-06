package com.github.etcdjava.kvstore;

public class KVCommand {
    private CommandType type;
    private String key;
    private String value;
    private String leaseId;       // PUT 时可关联 Lease
    private TxnRequest txn;       // type=TXN 时有值
    private long leaseTtlSeconds; // type=LEASE_GRANT 时有值

    public KVCommand() {}

    public static KVCommand put(String key, String value, String leaseId) {
        KVCommand c = new KVCommand();
        c.type = CommandType.PUT;
        c.key = key;
        c.value = value;
        c.leaseId = leaseId;
        return c;
    }

    public static KVCommand delete(String key) {
        KVCommand c = new KVCommand();
        c.type = CommandType.DELETE;
        c.key = key;
        return c;
    }

    public static KVCommand txn(TxnRequest txn) {
        KVCommand c = new KVCommand();
        c.type = CommandType.TXN;
        c.txn = txn;
        return c;
    }

    public static KVCommand leaseGrant(String leaseId, long ttlSeconds) {
        KVCommand c = new KVCommand();
        c.type = CommandType.LEASE_GRANT;
        c.leaseId = leaseId;
        c.leaseTtlSeconds = ttlSeconds;
        return c;
    }

    public static KVCommand leaseRevoke(String leaseId) {
        KVCommand c = new KVCommand();
        c.type = CommandType.LEASE_REVOKE;
        c.leaseId = leaseId;
        return c;
    }

    public static KVCommand leaseKeepAlive(String leaseId) {
        KVCommand c = new KVCommand();
        c.type = CommandType.LEASE_KEEPALIVE;
        c.leaseId = leaseId;
        return c;
    }

    public CommandType getType() { return type; }
    public void setType(CommandType type) { this.type = type; }
    public String getKey() { return key; }
    public void setKey(String key) { this.key = key; }
    public String getValue() { return value; }
    public void setValue(String value) { this.value = value; }
    public String getLeaseId() { return leaseId; }
    public void setLeaseId(String leaseId) { this.leaseId = leaseId; }
    public TxnRequest getTxn() { return txn; }
    public void setTxn(TxnRequest txn) { this.txn = txn; }
    public long getLeaseTtlSeconds() { return leaseTtlSeconds; }
    public void setLeaseTtlSeconds(long v) { this.leaseTtlSeconds = v; }
}
