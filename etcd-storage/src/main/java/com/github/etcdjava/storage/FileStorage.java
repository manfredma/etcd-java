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
            writeRecord(walOutput, payload);
        } catch (IOException e) {
            throw new StorageException("Failed to write WAL record", e);
        }
    }

    /**
     * 将一条记录写入指定输出流。格式：[4字节 length][4字节 CRC32(截断为int)][N字节 payload]。
     * CRC32 原始值为 long，此处有意截断为 int 存储（与读取端对称），使用 & 0xFFFFFFFFL 确保语义明确。
     */
    private void writeRecord(OutputStream out, byte[] payload) throws IOException {
        // CRC32 值截断为 int 存储，读取端也以 int 读取，两端对称，此处用掩码明确语义
        int checksum = (int) (computeCrc32(payload) & 0xFFFFFFFFL);
        ByteBuffer buf = ByteBuffer.allocate(8 + payload.length);
        buf.putInt(payload.length);
        buf.putInt(checksum);
        buf.put(payload);
        out.write(buf.array());
        out.flush();
    }

    private long computeCrc32(byte[] data) {
        CRC32 crc = new CRC32();
        crc.update(data);
        return crc.getValue();
    }

    private void replayWal() throws IOException {
        Path walPath = this.dataDir.resolve(WAL_DIR).resolve(WAL_FILE);
        if (!Files.exists(walPath)) {
            return;
        }
        long snapshotIndex = currentSnapshot.getMeta().getLastIncludedIndex();
        try (DataInputStream dis = new DataInputStream(
                new BufferedInputStream(new FileInputStream(walPath.toFile())))) {
            // 使用 EOFException 驱动循环，避免 available() 在 BufferedInputStream 下不可靠
            while (true) {
                int length;
                try {
                    length = dis.readInt();
                } catch (EOFException eof) {
                    break;
                }
                int expectedCrc = dis.readInt();
                byte[] payload = new byte[length];
                dis.readFully(payload);

                // CRC32 截断为 int 与写入端对称，使用掩码明确语义
                int actualCrc = (int) (computeCrc32(payload) & 0xFFFFFFFFL);
                if (actualCrc != expectedCrc) {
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
        // 按 index 去重，保留最后一条（处理崩溃导致的重复写入）
        Map<Long, LogEntry> deduped = new LinkedHashMap<>();
        for (LogEntry e : logCache) {
            deduped.put(e.getIndex(), e);
        }
        logCache.clear();
        logCache.addAll(deduped.values());
        // 保证 logCache 按 index 排序
        logCache.sort(Comparator.comparingLong(LogEntry::getIndex));
    }

    @Override
    public synchronized void appendEntries(List<LogEntry> entries) {
        for (LogEntry entry : entries) {
            logCache.add(entry);
            writeWalRecord(WalRecord.ofEntry(entry));
        }
    }

    @Override
    public synchronized List<LogEntry> getEntries(long fromIndex, long toIndex) {
        List<LogEntry> result = new ArrayList<>();
        for (LogEntry entry : logCache) {
            if (entry.getIndex() >= fromIndex && entry.getIndex() < toIndex) {
                result.add(entry);
            }
        }
        return result;
    }

    @Override
    public synchronized long getLastIndex() {
        if (!logCache.isEmpty()) {
            return logCache.get(logCache.size() - 1).getIndex();
        }
        return currentSnapshot.getMeta().getLastIncludedIndex();
    }

    @Override
    public synchronized long getTerm(long index) {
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
    public synchronized void saveHardState(HardState state) {
        this.hardState = state;
        writeWalRecord(WalRecord.ofState(state));
    }

    @Override
    public synchronized HardState loadHardState() {
        return hardState;
    }

    @Override
    public synchronized void saveSnapshot(Snapshot snapshot) {
        try {
            Path snapshotDir = dataDir.resolve(SNAPSHOT_DIR);
            Path metaTmp = snapshotDir.resolve(SNAPSHOT_META_FILE + ".tmp");
            Path dataTmp = snapshotDir.resolve(SNAPSHOT_DATA_FILE + ".tmp");
            Path metaPath = snapshotDir.resolve(SNAPSHOT_META_FILE);
            Path dataPath = snapshotDir.resolve(SNAPSHOT_DATA_FILE);

            // 先写到临时文件，避免崩溃时 meta 存在但 data 缺失
            mapper.writeValue(metaTmp.toFile(), snapshot.getMeta());
            Files.write(dataTmp, snapshot.getData());

            // 原子 rename：先 data 后 meta，读取端以 meta 存在作为快照完整性标志
            Files.move(dataTmp, dataPath,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
            Files.move(metaTmp, metaPath,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);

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
    public synchronized Snapshot loadSnapshot() {
        return currentSnapshot;
    }

    private void compactLog(long upToIndex) throws IOException {
        // 从内存缓存中移除快照之前的条目
        logCache.removeIf(e -> e.getIndex() <= upToIndex);
        Path walDir = dataDir.resolve(WAL_DIR);
        Path walPath = walDir.resolve(WAL_FILE);
        Path tmpPath = walDir.resolve(WAL_FILE + ".tmp");

        // 先写临时文件，避免崩溃时 WAL 为空
        walOutput.close();
        try (OutputStream tmp = new BufferedOutputStream(
                new FileOutputStream(tmpPath.toFile(), false))) {
            // 写入当前 hardState
            byte[] statePayload = mapper.writeValueAsBytes(WalRecord.ofState(hardState));
            writeRecord(tmp, statePayload);
            // 写入快照之后的所有日志
            for (LogEntry entry : logCache) {
                byte[] entryPayload = mapper.writeValueAsBytes(WalRecord.ofEntry(entry));
                writeRecord(tmp, entryPayload);
            }
        }
        // 原子 rename（同一文件系统内保证原子）
        Files.move(tmpPath, walPath,
                StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
        // 重新打开 WAL 追加写
        walOutput = new BufferedOutputStream(
                new FileOutputStream(walPath.toFile(), true));
    }

    @Override
    public synchronized void truncateFrom(long index) {
        logCache.removeIf(e -> e.getIndex() >= index);
        // 重写 WAL
        try {
            compactLog(currentSnapshot.getMeta().getLastIncludedIndex());
        } catch (IOException e) {
            throw new StorageException("Failed to truncate WAL", e);
        }
    }

    public synchronized void close() throws IOException {
        if (walOutput != null) {
            walOutput.close();
        }
    }
} // FileStorage 类结束
