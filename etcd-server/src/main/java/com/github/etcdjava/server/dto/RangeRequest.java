package com.github.etcdjava.server.dto;

public class RangeRequest {
    private String key;
    private String rangeEnd;  // 不为 null 时表示范围查询 [key, rangeEnd)

    public String getKey() { return key; }
    public void setKey(String key) { this.key = key; }
    public String getRangeEnd() { return rangeEnd; }
    public void setRangeEnd(String rangeEnd) { this.rangeEnd = rangeEnd; }
}
