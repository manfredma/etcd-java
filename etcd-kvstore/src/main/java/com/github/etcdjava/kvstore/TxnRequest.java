package com.github.etcdjava.kvstore;

import java.util.List;

public class TxnRequest {
    private List<TxnCompare> compare;
    private List<TxnOp> success;  // compare 全部成立时执行
    private List<TxnOp> failure;  // 任一 compare 不成立时执行

    public TxnRequest() {}

    public List<TxnCompare> getCompare() { return compare; }
    public void setCompare(List<TxnCompare> compare) { this.compare = compare; }
    public List<TxnOp> getSuccess() { return success; }
    public void setSuccess(List<TxnOp> success) { this.success = success; }
    public List<TxnOp> getFailure() { return failure; }
    public void setFailure(List<TxnOp> failure) { this.failure = failure; }
}
