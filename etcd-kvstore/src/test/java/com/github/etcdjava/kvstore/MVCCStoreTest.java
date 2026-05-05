package com.github.etcdjava.kvstore;

import org.junit.Before;
import org.junit.Test;
import java.util.List;
import static org.junit.Assert.*;

public class MVCCStoreTest {

    private MVCCStore store;

    @Before
    public void setUp() {
        store = new MVCCStore();
    }

    @Test
    public void testPutAndGet() {
        store.put("key1", "value1", null);
        KeyValue kv = store.get("key1");
        assertNotNull(kv);
        assertEquals("value1", kv.getValue());
        assertEquals(1, kv.getRevision());
    }

    @Test
    public void testRevisionIncrementsOnEachPut() {
        store.put("a", "1", null);
        store.put("b", "2", null);
        store.put("a", "3", null);
        assertEquals(3, store.getCurrentRevision());
        assertEquals(3, store.get("a").getRevision());
        assertEquals(1, store.get("a").getCreateRevision());
    }

    @Test
    public void testGetNonExistentKey() {
        assertNull(store.get("nonexistent"));
    }

    @Test
    public void testDelete() {
        store.put("key1", "value1", null);
        store.delete("key1");
        assertNull(store.get("key1"));
    }

    @Test
    public void testRange() {
        store.put("a", "1", null);
        store.put("b", "2", null);
        store.put("c", "3", null);
        List<KeyValue> result = store.getRange("a", "c");  // [a, c)
        assertEquals(2, result.size());
        assertEquals("a", result.get(0).getKey());
        assertEquals("b", result.get(1).getKey());
    }

    @Test
    public void testRangeWithPrefix() {
        store.put("/foo/a", "1", null);
        store.put("/foo/b", "2", null);
        store.put("/bar/c", "3", null);
        List<KeyValue> result = store.getByPrefix("/foo/");
        assertEquals(2, result.size());
    }
}
