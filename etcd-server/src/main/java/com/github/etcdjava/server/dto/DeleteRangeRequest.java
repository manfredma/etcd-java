package com.github.etcdjava.server.dto;

public class DeleteRangeRequest {
    private String key;
    private String rangeEnd;

    public String getKey() { return key; }
    public void setKey(String key) { this.key = key; }
    public String getRangeEnd() { return rangeEnd; }
    public void setRangeEnd(String rangeEnd) { this.rangeEnd = rangeEnd; }
}
