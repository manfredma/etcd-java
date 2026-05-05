package com.github.etcdjava.kvstore;

import java.util.List;

public class TxnProcessor {

    private final MVCCStore mvccStore;

    public TxnProcessor(MVCCStore mvccStore) {
        this.mvccStore = mvccStore;
    }

    /** 原子执行事务，返回 true 表示 success 路径执行，false 表示 failure 路径 */
    public synchronized boolean process(TxnRequest req) {
        boolean allMatch = evaluateCompares(req.getCompare());
        List<TxnOp> ops = allMatch ? req.getSuccess() : req.getFailure();
        if (ops != null) {
            for (TxnOp op : ops) {
                executeOp(op);
            }
        }
        return allMatch;
    }

    private boolean evaluateCompares(List<TxnCompare> compares) {
        if (compares == null || compares.isEmpty()) return true;
        for (TxnCompare c : compares) {
            if (!evaluate(c)) return false;
        }
        return true;
    }

    private boolean evaluate(TxnCompare c) {
        KeyValue kv = mvccStore.get(c.getKey());
        switch (c.getField()) {
            case VALUE: {
                String actual = kv != null ? kv.getValue() : "";
                return compare(actual, c.getValue(), c.getOp());
            }
            case CREATE_REVISION: {
                long actual = kv != null ? kv.getCreateRevision() : 0;
                return compare(actual, c.getVersion(), c.getOp());
            }
            case MOD_REVISION: {
                long actual = kv != null ? kv.getModRevision() : 0;
                return compare(actual, c.getVersion(), c.getOp());
            }
            case VERSION: {
                long actual = kv != null ? kv.getModRevision() : 0;
                return compare(actual, c.getVersion(), c.getOp());
            }
            default: return false;
        }
    }

    private boolean compare(String actual, String expected, TxnCompare.Op op) {
        int cmp = actual.compareTo(expected);
        return applyOp(cmp, op);
    }

    private boolean compare(long actual, long expected, TxnCompare.Op op) {
        int cmp = Long.compare(actual, expected);
        return applyOp(cmp, op);
    }

    private boolean applyOp(int cmp, TxnCompare.Op op) {
        switch (op) {
            case EQUAL: return cmp == 0;
            case NOT_EQUAL: return cmp != 0;
            case LESS: return cmp < 0;
            case GREATER: return cmp > 0;
            default: return false;
        }
    }

    private void executeOp(TxnOp op) {
        switch (op.getType()) {
            case PUT:
                mvccStore.put(op.getKey(), op.getValue(), op.getLeaseId());
                break;
            case DELETE:
                mvccStore.delete(op.getKey());
                break;
            case GET:
                // GET 操作只读，不修改状态
                break;
        }
    }
}
