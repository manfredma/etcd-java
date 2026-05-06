package com.github.etcdjava.server.dto;

import com.github.etcdjava.kvstore.KeyValue;
import com.github.etcdjava.kvstore.WatchEvent;
import java.util.List;
import java.util.Map;

public class ApiResponse {
    private ResponseHeader header;
    private List<KeyValue> kvs;
    private List<WatchEvent> events;
    private String error;
    private boolean succeeded;  // txn 结果
    private long leaseId;
    private long ttl;
    private List<Map<String, Object>> members;  // cluster members 列表

    public static ApiResponse ok(ResponseHeader header) {
        ApiResponse r = new ApiResponse();
        r.header = header;
        return r;
    }

    public static ApiResponse error(String message) {
        ApiResponse r = new ApiResponse();
        r.error = message;
        return r;
    }

    public ResponseHeader getHeader() { return header; }
    public void setHeader(ResponseHeader header) { this.header = header; }
    public List<KeyValue> getKvs() { return kvs; }
    public void setKvs(List<KeyValue> kvs) { this.kvs = kvs; }
    public List<WatchEvent> getEvents() { return events; }
    public void setEvents(List<WatchEvent> events) { this.events = events; }
    public String getError() { return error; }
    public void setError(String error) { this.error = error; }
    public boolean isSucceeded() { return succeeded; }
    public void setSucceeded(boolean succeeded) { this.succeeded = succeeded; }
    public long getLeaseId() { return leaseId; }
    public void setLeaseId(long leaseId) { this.leaseId = leaseId; }
    public long getTtl() { return ttl; }
    public void setTtl(long ttl) { this.ttl = ttl; }
    public List<Map<String, Object>> getMembers() { return members; }
    public void setMembers(List<Map<String, Object>> members) { this.members = members; }
}
