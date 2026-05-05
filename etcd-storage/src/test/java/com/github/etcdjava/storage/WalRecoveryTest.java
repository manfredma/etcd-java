package com.github.etcdjava.storage;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.*;

public class WalRecoveryTest {

    @Rule
    public TemporaryFolder tmpFolder = new TemporaryFolder();

    @Test
    public void testRecoveryAfterRestart() throws Exception {
        String dataDir = tmpFolder.getRoot().getAbsolutePath();

        // 第一次启动：写入数据
        FileStorage s1 = new FileStorage(dataDir);
        s1.appendEntries(Arrays.asList(
            new LogEntry(1, 1, EntryType.NORMAL, "hello".getBytes()),
            new LogEntry(2, 1, EntryType.NORMAL, "world".getBytes())
        ));
        s1.saveHardState(new HardState(1, "node-1", 2));
        s1.close();

        // 第二次启动：数据应从 WAL 恢复
        FileStorage s2 = new FileStorage(dataDir);
        assertEquals(2, s2.getLastIndex());
        List<LogEntry> entries = s2.getEntries(1, 3);
        assertEquals(2, entries.size());
        assertArrayEquals("hello".getBytes(), entries.get(0).getData());
        assertArrayEquals("world".getBytes(), entries.get(1).getData());

        HardState state = s2.loadHardState();
        assertEquals(1, state.getCurrentTerm());
        assertEquals("node-1", state.getVotedFor());
        s2.close();
    }

    @Test
    public void testSnapshotAndRecovery() throws Exception {
        String dataDir = tmpFolder.getRoot().getAbsolutePath();

        FileStorage s1 = new FileStorage(dataDir);
        s1.appendEntries(Arrays.asList(
            new LogEntry(1, 1, EntryType.NORMAL, "a".getBytes()),
            new LogEntry(2, 1, EntryType.NORMAL, "b".getBytes()),
            new LogEntry(3, 1, EntryType.NORMAL, "c".getBytes())
        ));
        // 保存快照（包含 index 1-2 的状态）
        Snapshot snap = new Snapshot(new SnapshotMeta(2, 1), "{\"a\":1}".getBytes());
        s1.saveSnapshot(snap);
        // 快照后 logCache 只剩 index=3 的条目
        assertEquals(3, s1.getLastIndex());
        s1.close();

        // 重启后：快照恢复 + WAL 中 index=3 的条目
        FileStorage s2 = new FileStorage(dataDir);
        assertEquals(3, s2.getLastIndex());
        Snapshot loaded = s2.loadSnapshot();
        assertEquals(2, loaded.getMeta().getLastIncludedIndex());
        assertArrayEquals("{\"a\":1}".getBytes(), loaded.getData());
        List<LogEntry> remaining = s2.getEntries(3, 4);
        assertEquals(1, remaining.size());
        assertEquals(3, remaining.get(0).getIndex());
        s2.close();
    }

    @Test
    public void testTruncateFrom() throws Exception {
        String dataDir = tmpFolder.getRoot().getAbsolutePath();

        FileStorage s1 = new FileStorage(dataDir);
        s1.appendEntries(Arrays.asList(
            new LogEntry(1, 1, EntryType.NORMAL, "a".getBytes()),
            new LogEntry(2, 1, EntryType.NORMAL, "b".getBytes()),
            new LogEntry(3, 2, EntryType.NORMAL, "c".getBytes())
        ));
        // 截断 index >= 2 的条目
        s1.truncateFrom(2);
        assertEquals(1, s1.getLastIndex());
        s1.close();

        // 重启后截断结果持久化
        FileStorage s2 = new FileStorage(dataDir);
        assertEquals(1, s2.getLastIndex());
        s2.close();
    }
}
