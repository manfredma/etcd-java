package com.github.etcdjava.storage;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.util.*;
import java.util.zip.CRC32;

/**
 * Storage 的文件系统实现。
 *
 * 目录结构：
 *   {dataDir}/wal/current.wal     — 当前 WAL 文件（追加写）
 *   {dataDir}/snapshot/snapshot.meta  — 快照元数据（JSON）
 *   {dataDir}/snapshot/snapshot.data  — 快照数据（二进制）
 *
 * WAL 记录格式（每条）：
 *   [4字节 payload长度][4字节 CRC32][N字节 JSON payload]
 */
public class FileStorage implements Storage {

    private static final String WAL_DIR = "wal";
    private static final String WAL_FILE = "current.wal";
    private static final String SNAPSHOT_DIR = "snapshot";
    private static final String SNAPSHOT_META_FILE = "snapshot.meta";
    private static final String SNAPSHOT_DATA_FILE = "snapshot.data";

    private final Path dataDir;
    private final ObjectMapper mapper;

    // 内存中的日志缓存（从快照之后的第一条到最新）
    private final List<LogEntry> logCache = new ArrayList<>();
    private HardState hardState = new HardState(0, null, 0);
    private Snapshot currentSnapshot = new Snapshot(new SnapshotMeta(0, 0), new byte[0]);

    private OutputStream walOutput;

    public FileStorage(String dataDir) throws IOException {
        this.dataDir = Paths.get(dataDir);
        this.mapper = new ObjectMapper();
        init();
    }

    private void init() throws IOException {
        Files.createDirectories(this.dataDir.resolve(WAL_DIR));
        Files.createDirectories(this.dataDir.resolve(SNAPSHOT_DIR));
        // 先加载快照，再回放 WAL
        loadSnapshotFromDisk();
        replayWal();
        // 打开 WAL 文件用于追加写
        Path walPath = this.dataDir.resolve(WAL_DIR).resolve(WAL_FILE);
        this.walOutput = new BufferedOutputStream(
            new FileOutputStream(walPath.toFile(), true));
    }

    private void writeWalRecord(WalRecord record) {
        try {
            byte[] payload = mapper.writeValueAsBytes(record);
            CRC32 crc32 = new CRC32();
            crc32.update(payload);
            long checksum = crc32.getValue();

            ByteBuffer buf = ByteBuffer.allocate(8 + payload.length);
            buf.putInt(payload.length);
            buf.putInt((int) checksum);
            buf.put(payload);

            walOutput.write(buf.array());
            walOutput.flush();
        } catch (IOException e) {
            throw new StorageException("Failed to write WAL record", e);
        }
    }

    private void replayWal() throws IOException {
        Path walPath = this.dataDir.resolve(WAL_DIR).resolve(WAL_FILE);
        if (!Files.exists(walPath)) {
            return;
        }
        long snapshotIndex = currentSnapshot.getMeta().getLastIncludedIndex();
        try (DataInputStream dis = new DataInputStream(
                new BufferedInputStream(new FileInputStream(walPath.toFile())))) {
            while (dis.available() > 0) {
                int length = dis.readInt();
                int expectedCrc = dis.readInt();
                byte[] payload = new byte[length];
                dis.readFully(payload);

                CRC32 crc32 = new CRC32();
                crc32.update(payload);
                if ((int) crc32.getValue() != expectedCrc) {
                    // CRC 校验失败：WAL 尾部可能因崩溃损坏，停止回放
                    break;
                }

                WalRecord record = mapper.readValue(payload, WalRecord.class);
                if (record.getType() == EntryType.STATE) {
                    this.hardState = record.getState();
                } else if (record.getType() == EntryType.NORMAL) {
                    LogEntry entry = record.getEntry();
                    // 只加载快照之后的条目
                    if (entry.getIndex() > snapshotIndex) {
                        logCache.add(entry);
                    }
                }
            }
        }
        // 保证 logCache 按 index 排序
        logCache.sort(Comparator.comparingLong(LogEntry::getIndex));
    }

    @Override
    public void appendEntries(List<LogEntry> entries) {
        for (LogEntry entry : entries) {
            logCache.add(entry);
            writeWalRecord(WalRecord.ofEntry(entry));
        }
    }

    @Override
    public List<LogEntry> getEntries(long fromIndex, long toIndex) {
        List<LogEntry> result = new ArrayList<>();
        for (LogEntry entry : logCache) {
            if (entry.getIndex() >= fromIndex && entry.getIndex() < toIndex) {
                result.add(entry);
            }
        }
        return result;
    }

    @Override
    public long getLastIndex() {
        if (!logCache.isEmpty()) {
            return logCache.get(logCache.size() - 1).getIndex();
        }
        return currentSnapshot.getMeta().getLastIncludedIndex();
    }

    @Override
    public long getTerm(long index) {
        if (index == currentSnapshot.getMeta().getLastIncludedIndex()) {
            return currentSnapshot.getMeta().getLastIncludedTerm();
        }
        for (LogEntry entry : logCache) {
            if (entry.getIndex() == index) {
                return entry.getTerm();
            }
        }
        throw new StorageException("Entry not found for index: " + index);
    }

    @Override
    public void saveHardState(HardState state) {
        this.hardState = state;
        writeWalRecord(WalRecord.ofState(state));
    }

    @Override
    public HardState loadHardState() {
        return hardState;
    }

    @Override
    public void saveSnapshot(Snapshot snapshot) {
        try {
            Path snapshotDir = dataDir.resolve(SNAPSHOT_DIR);
            // 写元数据
            Path metaPath = snapshotDir.resolve(SNAPSHOT_META_FILE);
            mapper.writeValue(metaPath.toFile(), snapshot.getMeta());
            // 写数据
            Path dataPath = snapshotDir.resolve(SNAPSHOT_DATA_FILE);
            Files.write(dataPath, snapshot.getData());
            this.currentSnapshot = snapshot;
            // 截断快照之前的 WAL 和内存缓存
            compactLog(snapshot.getMeta().getLastIncludedIndex());
        } catch (IOException e) {
            throw new StorageException("Failed to save snapshot", e);
        }
    }

    private void loadSnapshotFromDisk() throws IOException {
        Path metaPath = dataDir.resolve(SNAPSHOT_DIR).resolve(SNAPSHOT_META_FILE);
        Path dataPath = dataDir.resolve(SNAPSHOT_DIR).resolve(SNAPSHOT_DATA_FILE);
        if (!Files.exists(metaPath)) {
            return;
        }
        SnapshotMeta meta = mapper.readValue(metaPath.toFile(), SnapshotMeta.class);
        byte[] data = Files.exists(dataPath) ? Files.readAllBytes(dataPath) : new byte[0];
        this.currentSnapshot = new Snapshot(meta, data);
    }

    @Override
    public Snapshot loadSnapshot() {
        return currentSnapshot;
    }

    private void compactLog(long upToIndex) throws IOException {
        // 从内存缓存中移除快照之前的条目
        logCache.removeIf(e -> e.getIndex() <= upToIndex);
        // 重写 WAL 文件（只保留快照之后的条目和最新的 hardState）
        Path walPath = dataDir.resolve(WAL_DIR).resolve(WAL_FILE);
        walOutput.close();
        Files.deleteIfExists(walPath);
        walOutput = new BufferedOutputStream(
            new FileOutputStream(walPath.toFile(), false));
        // 重新写入当前 hardState
        writeWalRecord(WalRecord.ofState(hardState));
        // 重新写入快照之后的所有日志
        for (LogEntry entry : logCache) {
            writeWalRecord(WalRecord.ofEntry(entry));
        }
    }

    @Override
    public void truncateFrom(long index) {
        logCache.removeIf(e -> e.getIndex() >= index);
        // 重写 WAL
        try {
            compactLog(currentSnapshot.getMeta().getLastIncludedIndex());
        } catch (IOException e) {
            throw new StorageException("Failed to truncate WAL", e);
        }
    }

    public void close() throws IOException {
        if (walOutput != null) {
            walOutput.close();
        }
    }
} // FileStorage 类结束
