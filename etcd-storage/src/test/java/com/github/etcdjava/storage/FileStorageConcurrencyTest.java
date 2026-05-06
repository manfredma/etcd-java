package com.github.etcdjava.storage;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.util.*;
import java.util.concurrent.*;

import static org.junit.Assert.*;

public class FileStorageConcurrencyTest {

    @Rule
    public TemporaryFolder tmpFolder = new TemporaryFolder();

    private FileStorage storage;

    @Before
    public void setUp() throws Exception {
        storage = new FileStorage(tmpFolder.getRoot().getAbsolutePath());
    }

    @After
    public void tearDown() throws Exception {
        storage.close();
    }

    @Test
    public void testConcurrentAppendAndRead() throws Exception {
        int threadCount = 4;
        int entriesPerThread = 50;
        int totalEntries = threadCount * entriesPerThread;
        ExecutorService pool = Executors.newFixedThreadPool(threadCount);
        CountDownLatch latch = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();

        // 每个线程写入不同 index 段，避免 index 冲突
        for (int t = 0; t < threadCount; t++) {
            final int threadId = t;
            futures.add(pool.submit(() -> {
                try {
                    latch.await();
                    List<LogEntry> entries = new ArrayList<>();
                    for (int i = 0; i < entriesPerThread; i++) {
                        long idx = (long) threadId * entriesPerThread + i + 1;
                        entries.add(new LogEntry(idx, 1, EntryType.NORMAL,
                            ("data-" + idx).getBytes()));
                    }
                    storage.appendEntries(entries);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                return null;
            }));
        }

        latch.countDown();
        for (Future<?> f : futures) f.get(10, TimeUnit.SECONDS);
        pool.shutdown();

        // 验证所有条目都已写入（getEntries 覆盖全部 index 范围）
        List<LogEntry> all = storage.getEntries(1, totalEntries + 1);
        assertEquals(totalEntries, all.size());
    }

    @Test
    public void testConcurrentReadAndSaveHardState() throws Exception {
        storage.appendEntries(Collections.singletonList(
            new LogEntry(1, 1, EntryType.NORMAL, "init".getBytes())));

        ExecutorService pool = Executors.newFixedThreadPool(2);
        CountDownLatch latch = new CountDownLatch(1);

        Future<?> writer = pool.submit(() -> {
            try {
                latch.await();
                for (int i = 0; i < 100; i++) {
                    storage.saveHardState(new HardState(i, "node-1", i));
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return null;
        });

        Future<?> reader = pool.submit(() -> {
            try {
                latch.await();
                for (int i = 0; i < 100; i++) {
                    HardState s = storage.loadHardState();
                    assertNotNull(s);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return null;
        });

        latch.countDown();
        writer.get(10, TimeUnit.SECONDS);
        reader.get(10, TimeUnit.SECONDS);
        pool.shutdown();
    }

    @Test
    public void testWalDeduplicationOnReplay() throws Exception {
        String dataDir = tmpFolder.getRoot().getAbsolutePath();
        // 模拟同一 index 写入两次（崩溃重写场景）：直接通过正常 API 写两次相同 index
        // FileStorage 本身不阻止重复 index，去重在 replayWal 中
        FileStorage s1 = new FileStorage(dataDir);
        s1.appendEntries(Collections.singletonList(
            new LogEntry(1, 1, EntryType.NORMAL, "first".getBytes())));
        s1.appendEntries(Collections.singletonList(
            new LogEntry(1, 1, EntryType.NORMAL, "second".getBytes())));
        s1.close();

        FileStorage s2 = new FileStorage(dataDir);
        // 重放后去重，index=1 应只有一条
        List<LogEntry> entries = s2.getEntries(1, 2);
        assertEquals(1, entries.size());
        s2.close();
    }
}
