package com.github.etcdjava.kvstore;

import java.util.List;

/**
 * 事务处理器，实现 etcd 风格的 compare-and-swap（CAS）原子事务。
 *
 * <p>etcd 事务（Txn）的语义：
 * <pre>
 *   if (compare条件全部满足) {
 *       执行 success 操作列表
 *   } else {
 *       执行 failure 操作列表
 *   }
 * </pre>
 * 整个事务是原子的：compare 和 ops 作为一个整体执行，中间不会被其他操作打断。
 *
 * <p>compare 条件支持的字段（{@link TxnCompare.Field}）：
 * <ul>
 *   <li>{@code VALUE}：比较 key 的当前值（字符串比较）</li>
 *   <li>{@code CREATE_REVISION}：比较 key 首次创建时的 revision（用于检测 key 是否被重新创建）</li>
 *   <li>{@code MOD_REVISION}：比较 key 最后一次修改时的 revision（乐观锁）</li>
 *   <li>{@code VERSION}：比较 key 从创建以来的修改次数</li>
 * </ul>
 *
 * <p>compare 条件支持的操作符（{@link TxnCompare.Op}）：
 * EQUAL、NOT_EQUAL、LESS、GREATER。
 *
 * <p>典型使用场景（分布式锁的 compare-and-swap）：
 * <pre>
 *   Txn: if (key.createRevision == 0)  // key 不存在
 *           PUT key = "locked"         // 获取锁
 *        else
 *           GET key                    // 锁已被持有，返回当前值
 * </pre>
 *
 * <p>对应真实 etcd：真实 etcd 的事务实现位于 {@code etcd/server/etcdserver/api/v3rpc/util.go}，
 * 通过 {@code applyTxn()} 方法处理。本实现使用 synchronized 保证原子性，
 * 真实 etcd 通过 Raft 共识保证事务的全局顺序。
 *
 * <p>线程模型：{@link #process} 方法通过 {@code synchronized} 保证原子性。
 * 在 Raft 场景下，此方法由事件循环线程调用（KVStore.apply()），单线程执行，
 * synchronized 是额外的安全保障（防止直接调用 processTxn() 的并发场景）。
 */
public class TxnProcessor {

    private final MVCCStore mvccStore;

    /**
     * 创建事务处理器实例。
     *
     * @param mvccStore MVCC KV 存储，用于执行事务中的 GET/PUT/DELETE 操作
     */
    public TxnProcessor(MVCCStore mvccStore) {
        this.mvccStore = mvccStore;
    }

    /**
     * 原子执行事务：先评估 compare 条件，再执行对应的操作列表。
     *
     * <p>执行流程：
     * <ol>
     *   <li>评估所有 compare 条件（全部满足则 allMatch=true）</li>
     *   <li>若 allMatch=true，执行 success 操作列表；否则执行 failure 操作列表</li>
     *   <li>返回 allMatch 值，让客户端知道走了哪个分支</li>
     * </ol>
     *
     * <p>原子性保证：整个方法是 synchronized 的，compare 和 ops 作为一个整体执行，
     * 中间不会被其他 MVCCStore 操作打断（MVCCStore 的方法也是 synchronized 的，
     * 但 Java 的 synchronized 是可重入的，不会死锁）。
     *
     * @param req 事务请求，包含 compare 条件列表、success 操作列表和 failure 操作列表
     * @return true 表示 compare 条件全部满足，执行了 success 路径；
     *         false 表示至少一个条件不满足，执行了 failure 路径
     */
    public synchronized boolean process(TxnRequest req) {
        boolean allMatch = evaluateCompares(req.getCompare());
        // 根据 compare 结果选择执行路径
        List<TxnOp> ops = allMatch ? req.getSuccess() : req.getFailure();
        if (ops != null) {
            for (TxnOp op : ops) {
                executeOp(op);
            }
        }
        return allMatch;
    }

    /**
     * 评估所有 compare 条件，全部满足时返回 true。
     *
     * <p>短路求值：遇到第一个不满足的条件立即返回 false，不继续评估后续条件。
     * 空条件列表视为全部满足（返回 true），允许只有操作没有条件的事务。
     *
     * @param compares compare 条件列表，可为 null 或空列表
     * @return 所有条件均满足时返回 true，任一条件不满足时返回 false
     */
    private boolean evaluateCompares(List<TxnCompare> compares) {
        if (compares == null || compares.isEmpty()) {
            return true;
        }
        for (TxnCompare c : compares) {
            if (!evaluate(c)) return false;  // 短路求值：遇到不满足的条件立即返回
        }
        return true;
    }

    /**
     * 评估单个 compare 条件。
     *
     * <p>从 MVCCStore 读取 key 的当前值，根据 compare.field 提取对应字段，
     * 然后与 compare.value（或 compare.version）进行比较。
     * 若 key 不存在，VALUE 字段视为空字符串，数值字段视为 0。
     *
     * @param c 单个 compare 条件
     * @return 条件满足时返回 true
     */
    private boolean evaluate(TxnCompare c) {
        KeyValue kv = mvccStore.get(c.getKey());
        switch (c.getField()) {
            case VALUE: {
                // VALUE 比较：字符串比较，key 不存在时视为空字符串
                String actual = kv != null ? kv.getValue() : "";
                return compare(actual, c.getValue(), c.getOp());
            }
            case CREATE_REVISION: {
                // CREATE_REVISION 比较：key 不存在时视为 0（用于检测 key 是否存在）
                long actual = kv != null ? kv.getCreateRevision() : 0;
                return compare(actual, c.getVersion(), c.getOp());
            }
            case MOD_REVISION: {
                // MOD_REVISION 比较：乐观锁，检测 key 是否被并发修改
                long actual = kv != null ? kv.getModRevision() : 0;
                return compare(actual, c.getVersion(), c.getOp());
            }
            case VERSION: {
                // VERSION 比较：key 的修改次数，不存在时视为 0
                long actual = kv != null ? kv.getVersion() : 0;
                return compare(actual, c.getVersion(), c.getOp());
            }
            default: return false;
        }
    }

    /**
     * 字符串值比较（用于 VALUE 字段）。
     *
     * @param actual   实际值（从 MVCCStore 读取）
     * @param expected 期望值（来自 TxnCompare）
     * @param op       比较操作符
     * @return 比较结果
     */
    private boolean compare(String actual, String expected, TxnCompare.Op op) {
        int cmp = actual.compareTo(expected);
        return applyOp(cmp, op);
    }

    /**
     * 数值比较（用于 CREATE_REVISION、MOD_REVISION、VERSION 字段）。
     *
     * @param actual   实际值（从 MVCCStore 读取）
     * @param expected 期望值（来自 TxnCompare）
     * @param op       比较操作符
     * @return 比较结果
     */
    private boolean compare(long actual, long expected, TxnCompare.Op op) {
        int cmp = Long.compare(actual, expected);
        return applyOp(cmp, op);
    }

    /**
     * 将 compareTo 的结果应用到指定操作符。
     *
     * @param cmp compareTo 返回值（负数：actual &lt; expected，0：相等，正数：actual &gt; expected）
     * @param op  比较操作符（EQUAL/NOT_EQUAL/LESS/GREATER）
     * @return 操作符应用后的布尔结果
     */
    private boolean applyOp(int cmp, TxnCompare.Op op) {
        switch (op) {
            case EQUAL:     return cmp == 0;
            case NOT_EQUAL: return cmp != 0;
            case LESS:      return cmp < 0;
            case GREATER:   return cmp > 0;
            default:        return false;
        }
    }

    /**
     * 执行事务中的单个操作（PUT/DELETE/GET）。
     *
     * <p>GET 操作在事务中是只读的，不修改状态，主要用于 failure 路径中返回当前值
     * （本实现中 GET 结果不被收集，仅作为占位符）。
     *
     * @param op 要执行的事务操作
     */
    private void executeOp(TxnOp op) {
        switch (op.getType()) {
            case PUT:
                mvccStore.put(op.getKey(), op.getValue(), op.getLeaseId());
                break;
            case DELETE:
                mvccStore.delete(op.getKey());
                break;
            case GET:
                // GET 操作只读，不修改状态（结果不被本实现收集，仅作为占位符）
                break;
        }
    }
}
