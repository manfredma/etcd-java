package com.github.etcdjava.kvstore;

import java.util.*;
import java.util.function.Consumer;
import java.util.Iterator;

public class WatchManager {

    private static class Watcher {
        final String id;           // 唯一 watchId（UUID）
        final String key;          // 精确 key 或前缀
        final boolean isPrefix;
        final long sinceRevision;
        final Consumer<List<WatchEvent>> callback;

        Watcher(String id, String key, boolean isPrefix, long sinceRevision,
                Consumer<List<WatchEvent>> callback) {
            this.id = id;
            this.key = key;
            this.isPrefix = isPrefix;
            this.sinceRevision = sinceRevision;
            this.callback = callback;
        }

        boolean matches(String eventKey) {
            return isPrefix ? eventKey.startsWith(key) : eventKey.equals(key);
        }
    }

    private final List<Watcher> watchers = Collections.synchronizedList(new ArrayList<>());

    public String watch(String key, long sinceRevision, Consumer<List<WatchEvent>> callback) {
        String id = UUID.randomUUID().toString();
        watchers.add(new Watcher(id, key, false, sinceRevision, callback));
        return id;
    }

    public String watchPrefix(String prefix, long sinceRevision,
                              Consumer<List<WatchEvent>> callback) {
        String id = UUID.randomUUID().toString();
        watchers.add(new Watcher(id, prefix, true, sinceRevision, callback));
        return id;
    }

    /** 当 key 发生变更时调用，通知所有匹配的 Watcher */
    public void notify(String key, WatchEvent event) {
        List<Watcher> toFire = new ArrayList<>();
        // 仅在 synchronized 块内做集合操作，不调用 callback，避免持锁时 callback 再次进入 watch() 导致死锁
        synchronized (watchers) {
            Iterator<Watcher> it = watchers.iterator();
            while (it.hasNext()) {
                Watcher w = it.next();
                if (w.matches(key) && event.getKv().getRevision() > w.sinceRevision) {
                    toFire.add(w);
                    it.remove();  // 触发一次后移除（Long Polling 模式：一次请求一次响应）
                }
            }
        }
        // 锁外调用 callback，避免死锁
        for (Watcher w : toFire) {
            w.callback.accept(Collections.singletonList(event));
        }
    }

    /** 通过 watchId 注销 Watcher（Long Polling 超时时调用） */
    public void unwatch(String watchId) {
        synchronized (watchers) {
            watchers.removeIf(w -> w.id.equals(watchId));
        }
    }
}
