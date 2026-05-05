package com.github.etcdjava.storage;

import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.*;

public class FileStorageTest {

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
    public void testAppendAndGetEntries() throws Exception {
        LogEntry e1 = new LogEntry(1, 1, EntryType.NORMAL, "cmd1".getBytes());
        LogEntry e2 = new LogEntry(2, 1, EntryType.NORMAL, "cmd2".getBytes());
        storage.appendEntries(Arrays.asList(e1, e2));

        List<LogEntry> result = storage.getEntries(1, 3);
        assertEquals(2, result.size());
        assertEquals(1, result.get(0).getIndex());
        assertEquals(2, result.get(1).getIndex());
        assertArrayEquals("cmd1".getBytes(), result.get(0).getData());
    }

    @Test
    public void testGetLastIndex_emptyStorage() {
        assertEquals(0, storage.getLastIndex());
    }

    @Test
    public void testGetLastIndex_afterAppend() {
        storage.appendEntries(Arrays.asList(
            new LogEntry(1, 1, EntryType.NORMAL, new byte[0]),
            new LogEntry(2, 1, EntryType.NORMAL, new byte[0])
        ));
        assertEquals(2, storage.getLastIndex());
    }

    @Test
    public void testSaveAndLoadHardState() {
        HardState state = new HardState(3, "node-2", 5);
        storage.saveHardState(state);

        HardState loaded = storage.loadHardState();
        assertEquals(3, loaded.getCurrentTerm());
        assertEquals("node-2", loaded.getVotedFor());
        assertEquals(5, loaded.getCommitIndex());
    }

    @Test
    public void testInitialHardState() {
        HardState state = storage.loadHardState();
        assertEquals(0, state.getCurrentTerm());
        assertNull(state.getVotedFor());
        assertEquals(0, state.getCommitIndex());
    }
}
