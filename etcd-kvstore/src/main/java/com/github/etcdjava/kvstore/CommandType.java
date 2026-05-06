package com.github.etcdjava.kvstore;

public enum CommandType {
    PUT, DELETE, TXN,
    LEASE_GRANT, LEASE_REVOKE, LEASE_KEEPALIVE
}
