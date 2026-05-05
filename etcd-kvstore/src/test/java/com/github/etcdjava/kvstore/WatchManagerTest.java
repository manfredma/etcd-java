package com.github.etcdjava.kvstore;

import org.junit.Before;
import org.junit.Test;
import java.util.List;
import java.util.concurrent.*;
import static org.junit.Assert.*;

public class WatchManagerTest {

    private WatchManager watchManager;

    @Before
    public void setUp() {
        watchManager = new WatchManager();
    }

    @Test
    public void testWatchTriggeredOnPut() throws Exception {
        CompletableFuture<List<WatchEvent>> future = new CompletableFuture<>();
        watchManager.watch("key1", 0, future::complete);

        WatchEvent event = new WatchEvent(WatchEventType.PUT,
            new KeyValue("key1", "v1", 1, 1, 1, null), null);
        watchManager.notify("key1", event);

        List<WatchEvent> events = future.get(1, TimeUnit.SECONDS);
        assertEquals(1, events.size());
        assertEquals(WatchEventType.PUT, events.get(0).getType());
        assertEquals("v1", events.get(0).getKv().getValue());
    }

    @Test
    public void testWatchNotTriggeredForOtherKey() throws Exception {
        CompletableFuture<List<WatchEvent>> future = new CompletableFuture<>();
        watchManager.watch("key1", 0, future::complete);

        WatchEvent event = new WatchEvent(WatchEventType.PUT,
            new KeyValue("key2", "v2", 1, 1, 1, null), null);
        watchManager.notify("key2", event);

        assertFalse(future.isDone());
    }

    @Test
    public void testPrefixWatch() throws Exception {
        CompletableFuture<List<WatchEvent>> future = new CompletableFuture<>();
        watchManager.watchPrefix("/foo/", 0, future::complete);

        WatchEvent event = new WatchEvent(WatchEventType.PUT,
            new KeyValue("/foo/bar", "v1", 1, 1, 1, null), null);
        watchManager.notify("/foo/bar", event);

        List<WatchEvent> events = future.get(1, TimeUnit.SECONDS);
        assertEquals(1, events.size());
    }
}
