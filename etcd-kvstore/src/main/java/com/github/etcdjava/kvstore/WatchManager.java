package com.github.etcdjava.kvstore;

import java.util.*;
import java.util.function.Consumer;
import java.util.Iterator;

/**
 * Watch 订阅管理器，实现 etcd 风格的键变更通知机制（Long Polling 模式）。
 *
 * <p>Watch 是 etcd 的核心特性之一，允许客户端订阅特定 key 或 key 前缀的变更事件。
 * 本实现采用 Long Polling 模式（一次请求对应一次响应）：
 * <ul>
 *   <li>客户端注册一个 Watcher（携带 key、sinceRevision 和回调函数）</li>
 *   <li>当对应的 key 发生变更且 revision &gt; sinceRevision 时，回调被调用一次</li>
 *   <li>回调调用后，Watcher 自动从列表中移除（一次性触发）</li>
 *   <li>若超时未触发，HTTP 层调用 unwatch() 注销 Watcher</li>
 * </ul>
 *
 * <p>与真实 etcd 的 Watch 差异：真实 etcd 的 Watch 是持久订阅（基于 gRPC 流式 RPC），
 * 一次注册可以持续接收多个事件，直到显式取消。本实现的 Long Polling 模式
 * 每次请求只能接收一个事件，客户端需要在收到事件后重新注册。
 *
 * <p>死锁预防设计：{@link #notify} 方法采用"先收集、锁外调用"的两阶段模式：
 * <ol>
 *   <li>在 synchronized 块内收集匹配的 Watcher 并从列表中移除（不调用回调）</li>
 *   <li>在 synchronized 块外调用回调（callback 可能触发 watch() 注册新 Watcher）</li>
 * </ol>
 * 若在 synchronized 块内调用 callback，callback 中的 watch() 调用会尝试获取同一锁，
 * 导致死锁。此两阶段模式避免了这一问题。
 *
 * <p>对应真实 etcd：真实 etcd 的 Watch 实现位于 {@code etcd/server/storage/mvcc/watchable_store.go}，
 * 使用 gRPC 流式 RPC 和 watchGroup 管理订阅。本实现是简化版，适合教学目的。
 *
 * <p>线程模型：
 * <ul>
 *   <li>{@link #watch}/{@link #watchPrefix}/{@link #unwatch}：由 HTTP 处理线程调用</li>
 *   <li>{@link #notify}：由 Raft 事件循环线程（通过 KVStore.apply()）调用</li>
 *   <li>所有对 watchers 列表的访问均通过 synchronized(watchers) 保护</li>
 * </ul>
 */
public class WatchManager {

    /**
     * 内部 Watcher 数据类，封装一次 Watch 订阅的所有信息。
     */
    private static class Watcher {
        /** 唯一 watchId（UUID），用于 unwatch() 注销 */
        final String id;
        /** 监听的 key 或前缀 */
        final String key;
        /** true 表示前缀匹配，false 表示精确匹配 */
        final boolean isPrefix;
        /**
         * 只通知 revision &gt; sinceRevision 的事件。
         * 客户端通过此字段避免收到已处理过的旧事件（幂等性保证）。
         */
        final long sinceRevision;
        /** 事件回调函数，接收匹配的 WatchEvent 列表 */
        final Consumer<List<WatchEvent>> callback;

        Watcher(String id, String key, boolean isPrefix, long sinceRevision,
                Consumer<List<WatchEvent>> callback) {
            this.id = id;
            this.key = key;
            this.isPrefix = isPrefix;
            this.sinceRevision = sinceRevision;
            this.callback = callback;
        }

        /**
         * 判断此 Watcher 是否匹配给定的 eventKey。
         *
         * @param eventKey 发生变更的 key
         * @return 精确匹配模式下：eventKey.equals(key)；前缀匹配模式下：eventKey.startsWith(key)
         */
        boolean matches(String eventKey) {
            return isPrefix ? eventKey.startsWith(key) : eventKey.equals(key);
        }
    }

    /**
     * 活跃的 Watcher 列表，使用 Collections.synchronizedList 包装保证线程安全。
     * 注意：虽然使用了 synchronizedList，但在迭代时仍需手动 synchronized，
     * 因为 synchronizedList 只保证单个操作的原子性，不保证迭代的原子性。
     */
    private final List<Watcher> watchers = Collections.synchronizedList(new ArrayList<>());

    /**
     * 注册一个精确 key 匹配的 Watch 订阅。
     *
     * <p>当 key 发生变更且新 revision &gt; sinceRevision 时，callback 被调用一次。
     * 调用后 Watcher 自动注销（Long Polling 模式）。
     *
     * @param key           要监听的精确 key
     * @param sinceRevision 只通知此 revision 之后的事件（0 表示通知所有事件）
     * @param callback      事件回调，接收包含单个 WatchEvent 的列表
     * @return watchId（UUID），可用于 unwatch() 提前注销
     */
    public String watch(String key, long sinceRevision, Consumer<List<WatchEvent>> callback) {
        String id = UUID.randomUUID().toString();
        watchers.add(new Watcher(id, key, false, sinceRevision, callback));
        return id;
    }

    /**
     * 注册一个前缀匹配的 Watch 订阅。
     *
     * <p>当任何以 prefix 开头的 key 发生变更且新 revision &gt; sinceRevision 时，
     * callback 被调用一次。
     *
     * @param prefix        要监听的 key 前缀
     * @param sinceRevision 只通知此 revision 之后的事件（0 表示通知所有事件）
     * @param callback      事件回调，接收包含单个 WatchEvent 的列表
     * @return watchId（UUID），可用于 unwatch() 提前注销
     */
    public String watchPrefix(String prefix, long sinceRevision,
                              Consumer<List<WatchEvent>> callback) {
        String id = UUID.randomUUID().toString();
        watchers.add(new Watcher(id, prefix, true, sinceRevision, callback));
        return id;
    }

    /**
     * 当 key 发生变更时调用，通知所有匹配的 Watcher。
     *
     * <p>死锁预防（两阶段模式）：
     * <ol>
     *   <li>第一阶段（持锁）：在 synchronized(watchers) 块内，遍历 Watcher 列表，
     *       收集所有匹配的 Watcher 到 toFire 列表，并从 watchers 中移除它们。
     *       此阶段不调用任何外部方法，持锁时间最短。</li>
     *   <li>第二阶段（释放锁后）：遍历 toFire 列表，调用每个 Watcher 的 callback。
     *       callback 中可能调用 watch() 注册新 Watcher（需要获取 watchers 的锁），
     *       但此时外层锁已释放，不会死锁。</li>
     * </ol>
     *
     * <p>若在 synchronized 块内调用 callback，callback 中的 watch() 调用会尝试获取
     * {@code synchronized(watchers)} 锁，而外层已持有此锁，导致死锁。
     *
     * @param key   发生变更的 key
     * @param event 变更事件（包含 eventType、kv、prevKv 等信息）
     */
    public void notify(String key, WatchEvent event) {
        List<Watcher> toFire = new ArrayList<>();
        // 第一阶段：持锁，仅做集合操作（收集匹配的 Watcher 并移除），不调用 callback
        synchronized (watchers) {
            Iterator<Watcher> it = watchers.iterator();
            while (it.hasNext()) {
                Watcher w = it.next();
                // 匹配条件：key 匹配 + 事件 revision 大于 sinceRevision
                if (w.matches(key) && event.getKv().getRevision() > w.sinceRevision) {
                    toFire.add(w);
                    it.remove();  // 触发一次后移除（Long Polling 模式：一次请求一次响应）
                }
            }
        }
        // 第二阶段：释放锁后调用 callback，避免 callback 内的 watch() 导致死锁
        for (Watcher w : toFire) {
            w.callback.accept(Collections.singletonList(event));
        }
    }

    /**
     * 通过 watchId 注销 Watcher（Long Polling 超时时调用）。
     *
     * <p>HTTP 层在 Long Polling 超时后调用此方法，防止超时的 Watcher 占用内存，
     * 并通知等待的 HTTP 响应线程（通过 CompletableFuture 超时机制）。
     *
     * @param watchId 要注销的 Watcher ID（由 watch() 或 watchPrefix() 返回）
     */
    public void unwatch(String watchId) {
        synchronized (watchers) {
            watchers.removeIf(w -> w.id.equals(watchId));
        }
    }
}
