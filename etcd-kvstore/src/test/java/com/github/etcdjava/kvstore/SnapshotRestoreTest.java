package com.github.etcdjava.kvstore;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.etcdjava.storage.EntryType;
import com.github.etcdjava.storage.LogEntry;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.*;

public class SnapshotRestoreTest {

    private KVStore kvStore;
    private ObjectMapper mapper;

    @Before
    public void setUp() {
        kvStore = new KVStore();
        mapper = new ObjectMapper();
    }

    @Test
    public void testSnapshotRestoresRevision() throws Exception {
        // 模拟 apply 多次写入
        for (int i = 1; i <= 5; i++) {
            KVCommand cmd = KVCommand.put("key" + i, "val" + i, null);
            kvStore.apply(new LogEntry(i, 1, EntryType.NORMAL, mapper.writeValueAsBytes(cmd)));
        }
        long revisionBeforeSnapshot = kvStore.getCurrentRevision();
        assertEquals(5, revisionBeforeSnapshot);

        // 拍快照
        byte[] snapshot = kvStore.takeSnapshot();

        // 创建新的 KVStore 并恢复快照
        KVStore restored = new KVStore();
        try {
            restored.applySnapshot(snapshot);

            // revision 应该被正确恢复
            assertEquals(revisionBeforeSnapshot, restored.getCurrentRevision());

            // 所有 key 应该存在
            for (int i = 1; i <= 5; i++) {
                KeyValue kv = restored.get("key" + i);
                assertNotNull("key" + i + " should exist after restore", kv);
                assertEquals("val" + i, kv.getValue());
            }
        } finally {
            restored.stop();
        }
    }

    @Test
    public void testSnapshotRestoreDoesNotLeaveStaleKeys() throws Exception {
        // 写入 key1
        kvStore.apply(new LogEntry(1, 1, EntryType.NORMAL,
            mapper.writeValueAsBytes(KVCommand.put("key1", "v1", null))));
        // 删除 key1
        kvStore.apply(new LogEntry(2, 1, EntryType.NORMAL,
            mapper.writeValueAsBytes(KVCommand.delete("key1"))));
        // 写入 key2
        kvStore.apply(new LogEntry(3, 1, EntryType.NORMAL,
            mapper.writeValueAsBytes(KVCommand.put("key2", "v2", null))));

        byte[] snapshot = kvStore.takeSnapshot();

        KVStore restored = new KVStore();
        try {
            restored.applySnapshot(snapshot);

            // key1 已删除，不应在恢复后出现
            assertNull("key1 should not exist after restore (was deleted)", restored.get("key1"));
            assertNotNull("key2 should exist after restore", restored.get("key2"));

            // revision 应为 3（3 次操作）
            assertEquals(3, restored.getCurrentRevision());
        } finally {
            restored.stop();
        }
    }

    @Test
    public void testSnapshotRevisionIsHigherThanKeyCount() throws Exception {
        // 写入再删除，使 revision 高于存活 key 数量
        for (int i = 1; i <= 3; i++) {
            kvStore.apply(new LogEntry(i * 2 - 1, 1, EntryType.NORMAL,
                mapper.writeValueAsBytes(KVCommand.put("k" + i, "v" + i, null))));
            kvStore.apply(new LogEntry(i * 2, 1, EntryType.NORMAL,
                mapper.writeValueAsBytes(KVCommand.delete("k" + i))));
        }
        // 再写 2 个存活 key
        kvStore.apply(new LogEntry(7, 1, EntryType.NORMAL,
            mapper.writeValueAsBytes(KVCommand.put("alive1", "a1", null))));
        kvStore.apply(new LogEntry(8, 1, EntryType.NORMAL,
            mapper.writeValueAsBytes(KVCommand.put("alive2", "a2", null))));

        // revision=8，但存活 key 只有 2 个
        assertEquals(8, kvStore.getCurrentRevision());

        byte[] snapshot = kvStore.takeSnapshot();

        KVStore restored = new KVStore();
        try {
            restored.applySnapshot(snapshot);

            // revision 应为 8，而不是 2（存活 key 数量）
            assertEquals(8, restored.getCurrentRevision());
            assertNotNull(restored.get("alive1"));
            assertNotNull(restored.get("alive2"));
        } finally {
            restored.stop();
        }
    }
}
