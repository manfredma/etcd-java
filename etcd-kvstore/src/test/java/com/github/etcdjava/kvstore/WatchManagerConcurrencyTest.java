package com.github.etcdjava.kvstore;

import org.junit.Before;
import org.junit.Test;

import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.Assert.*;

public class WatchManagerConcurrencyTest {

    private WatchManager watchManager;

    @Before
    public void setUp() {
        watchManager = new WatchManager();
    }

    @Test
    public void testNotifyDoesNotDeadlockWhenCallbackRegistersNewWatch() throws Exception {
        CountDownLatch done = new CountDownLatch(1);

        // callback 内部注册新的 watch（模拟客户端收到事件后立即重新注册）
        // 如果 notify 持锁调用 callback，则此处会死锁
        watchManager.watch("key1", 0, events -> {
            watchManager.watch("key1", 1, ev2 -> {});
            done.countDown();
        });

        WatchEvent event = new WatchEvent(WatchEventType.PUT,
            new KeyValue("key1", "v1", 1, 1, 1, null, 1L), null);

        ExecutorService pool = Executors.newSingleThreadExecutor();
        Future<?> future = pool.submit(() -> watchManager.notify("key1", event));

        boolean completed = done.await(3, TimeUnit.SECONDS);
        assertTrue("notify should complete without deadlock", completed);
        future.get(3, TimeUnit.SECONDS);
        pool.shutdown();
    }

    @Test
    public void testConcurrentNotifyAndWatch() throws Exception {
        int count = 50;
        CountDownLatch latch = new CountDownLatch(count);
        ExecutorService pool = Executors.newFixedThreadPool(4);

        for (int i = 0; i < count; i++) {
            final int idx = i;
            watchManager.watch("key" + idx, 0, events -> latch.countDown());
            pool.submit(() -> {
                WatchEvent ev = new WatchEvent(WatchEventType.PUT,
                    new KeyValue("key" + idx, "v", idx + 1, 1, idx + 1, null, 1L), null);
                watchManager.notify("key" + idx, ev);
            });
        }

        assertTrue("All watches should be triggered", latch.await(5, TimeUnit.SECONDS));
        pool.shutdown();
    }

    @Test
    public void testSinceRevisionFiltersOldEvents() throws Exception {
        AtomicBoolean triggered = new AtomicBoolean(false);
        // sinceRevision=5，revision=3 的事件不应触发
        watchManager.watch("key1", 5, events -> triggered.set(true));

        WatchEvent oldEvent = new WatchEvent(WatchEventType.PUT,
            new KeyValue("key1", "v1", 3, 1, 3, null, 1L), null);
        watchManager.notify("key1", oldEvent);

        assertFalse("Watch with sinceRevision=5 should not fire for revision=3", triggered.get());

        // revision=6 的事件应触发
        CountDownLatch latch = new CountDownLatch(1);
        watchManager.watch("key1", 5, events -> latch.countDown());
        WatchEvent newEvent = new WatchEvent(WatchEventType.PUT,
            new KeyValue("key1", "v2", 6, 1, 6, null, 2L), null);
        watchManager.notify("key1", newEvent);

        assertTrue("Watch with sinceRevision=5 should fire for revision=6",
            latch.await(1, TimeUnit.SECONDS));
    }

    @Test
    public void testWatcherRemovedAfterFiring() throws Exception {
        CountDownLatch latch = new CountDownLatch(1);
        watchManager.watch("key1", 0, events -> latch.countDown());

        WatchEvent event = new WatchEvent(WatchEventType.PUT,
            new KeyValue("key1", "v1", 1, 1, 1, null, 1L), null);

        // 第一次 notify，watcher 应触发并被移除
        watchManager.notify("key1", event);
        assertTrue(latch.await(1, TimeUnit.SECONDS));

        // 第二次 notify，watcher 已移除，不应再触发
        AtomicBoolean firedAgain = new AtomicBoolean(false);
        watchManager.notify("key1", event);
        assertFalse("Watcher should have been removed after first fire", firedAgain.get());
    }
}
