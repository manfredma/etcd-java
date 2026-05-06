package com.github.etcdjava.storage;

import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.file.*;
import java.util.*;
import java.util.zip.CRC32;

/**
 * {@link Storage} 的文件系统实现，使用 WAL 文件持久化日志和硬状态，使用独立目录存储快照。
 *
 * <p>目录结构：
 * <pre>
 *   {dataDir}/
 *     wal/
 *       current.wal          — 当前 WAL 文件（仅追加写，包含日志条目和硬状态记录）
 *       current.wal.tmp      — WAL 压缩时的临时文件（compactLog 使用）
 *     snapshot/
 *       snapshot.meta        — 快照元数据（JSON 格式）
 *       snapshot.data        — 快照数据（状态机序列化字节）
 *       snapshot.meta.tmp    — 快照写入时的临时文件
 *       snapshot.data.tmp    — 快照写入时的临时文件
 * </pre>
 *
 * <p>WAL 记录格式（每条记录）：
 * <pre>
 *   [4字节 int: payload 字节长度]
 *   [4字节 int: CRC32 校验和（截断为 int）]
 *   [N字节: JSON 序列化的 WalRecord]
 * </pre>
 * CRC32 用于检测 WAL 尾部因进程崩溃导致的不完整写入（partial write）。
 * 回放时遇到 CRC 校验失败即停止，丢弃尾部损坏的记录。
 *
 * <p>崩溃安全策略：
 * <ol>
 *   <li>快照写入：先写临时文件，再原子 rename（先 data 后 meta），
 *       以 meta 文件是否存在作为快照完整性标志。</li>
 *   <li>WAL 压缩：先将压缩后的内容写入 .tmp 文件，再原子 rename 覆盖原文件，
 *       避免压缩过程中崩溃导致 WAL 为空。</li>
 * </ol>
 *
 * <p>对应真实 etcd：真实 etcd 的 WAL 实现位于 {@code etcd/server/storage/wal} 包，
 * 使用 protobuf + CRC32 帧格式，支持 WAL 文件分段（segment）。本实现使用单一 WAL 文件
 * 和 JSON 序列化，适合教学但不适合生产环境的大规模写入场景。
 *
 * <p>线程模型：所有公共方法均通过 {@code synchronized} 保证线程安全。
 * WAL 追加写（{@code walOutput}）和内存缓存（{@code logCache}）均在同一锁下操作。
 * 初始化方法 {@link #init()} 在构造器中单线程调用，无并发问题。
 */
public class FileStorage implements Storage {

    private static final String WAL_DIR = "wal";
    private static final String WAL_FILE = "current.wal";
    private static final String SNAPSHOT_DIR = "snapshot";
    private static final String SNAPSHOT_META_FILE = "snapshot.meta";
    private static final String SNAPSHOT_DATA_FILE = "snapshot.data";

    private final Path dataDir;
    private final ObjectMapper mapper;

    /**
     * 内存日志缓存：存储快照 lastIncludedIndex 之后的所有日志条目，按 index 升序排列。
     * 读取时直接从缓存返回，避免每次都扫描磁盘文件。
     */
    private final List<LogEntry> logCache = new ArrayList<>();
    /** 当前已持久化的硬状态，随 saveHardState() 调用更新 */
    private HardState hardState = new HardState(0, null, 0);
    /** 当前已持久化的最新快照，isEmpty()=true 表示无快照 */
    private Snapshot currentSnapshot = new Snapshot(new SnapshotMeta(0, 0), new byte[0]);

    /** WAL 文件的追加写输出流，使用 BufferedOutputStream 减少 flush 次数 */
    private OutputStream walOutput;

    /**
     * 创建 FileStorage 实例，初始化目录结构并从磁盘恢复状态。
     *
     * <p>初始化顺序：先加载快照（确定 lastIncludedIndex），再回放 WAL（只加载快照之后的条目），
     * 最后打开 WAL 文件用于后续追加写。此顺序保证内存状态与磁盘一致。
     *
     * @param dataDir 数据目录路径，不存在时自动创建
     * @throws IOException 目录创建失败或文件读取失败时抛出
     */
    public FileStorage(String dataDir) throws IOException {
        this.dataDir = Paths.get(dataDir);
        this.mapper = new ObjectMapper();
        init();
    }

    /**
     * 初始化存储目录、加载已有数据并打开 WAL 追加写流。
     *
     * <p>初始化步骤：
     * <ol>
     *   <li>创建 wal/ 和 snapshot/ 目录（已存在则忽略）</li>
     *   <li>从磁盘加载快照（若存在）</li>
     *   <li>回放 WAL 文件，恢复内存日志缓存和硬状态</li>
     *   <li>以追加模式打开 WAL 文件（append=true），后续写入不覆盖已有内容</li>
     * </ol>
     */
    private void init() throws IOException {
        Files.createDirectories(this.dataDir.resolve(WAL_DIR));
        Files.createDirectories(this.dataDir.resolve(SNAPSHOT_DIR));
        // 先加载快照，再回放 WAL（回放时需要 snapshotIndex 过滤旧条目）
        loadSnapshotFromDisk();
        replayWal();
        // 打开 WAL 文件用于追加写（append=true 保证不覆盖已有记录）
        Path walPath = this.dataDir.resolve(WAL_DIR).resolve(WAL_FILE);
        this.walOutput = new BufferedOutputStream(
            new FileOutputStream(walPath.toFile(), true));
    }

    /**
     * 将一条 WalRecord 序列化并写入 WAL 文件。
     *
     * <p>序列化为 JSON 后调用 {@link #writeRecord} 添加长度和 CRC32 帧头。
     *
     * @param record 要写入的 WAL 记录，不得为 null
     * @throws StorageException WAL 写入失败时包装 IOException 抛出
     */
    private void writeWalRecord(WalRecord record) {
        try {
            byte[] payload = mapper.writeValueAsBytes(record);
            writeRecord(walOutput, payload);
        } catch (IOException e) {
            throw new StorageException("Failed to write WAL record", e);
        }
    }

    /**
     * 将一条记录以带帧头的格式写入指定输出流。
     *
     * <p>帧格式：{@code [4字节 int: length][4字节 int: CRC32][N字节: payload]}。
     * CRC32 原始值为 64 位 long，此处截断为 32 位 int 存储（{@code & 0xFFFFFFFFL} 明确语义）。
     * 读取端（{@link #replayWal}）以同样方式读取 int 并比较，两端对称，校验仍然有效。
     *
     * <p>写入后立即 flush，保证操作系统缓冲区中的数据被写入内核，
     * 但不保证 fsync（数据落盘）。生产环境应在写入后调用 FileDescriptor.sync()。
     *
     * @param out     目标输出流
     * @param payload 要写入的 JSON payload 字节
     * @throws IOException 写入失败时抛出
     */
    private void writeRecord(OutputStream out, byte[] payload) throws IOException {
        // CRC32 值截断为 int 存储，读取端也以 int 读取，两端对称，此处用掩码明确语义
        int checksum = (int) (computeCrc32(payload) & 0xFFFFFFFFL);
        ByteBuffer buf = ByteBuffer.allocate(8 + payload.length);
        buf.putInt(payload.length);   // 4字节：payload 长度
        buf.putInt(checksum);          // 4字节：CRC32 校验和（截断为 int）
        buf.put(payload);              // N字节：JSON payload
        out.write(buf.array());
        out.flush();
    }

    /**
     * 计算字节数组的 CRC32 校验值。
     *
     * @param data 要校验的字节数组
     * @return CRC32 校验值（0 到 2^32-1 范围的 long）
     */
    private long computeCrc32(byte[] data) {
        CRC32 crc = new CRC32();
        crc.update(data);
        return crc.getValue();
    }

    /**
     * 回放 WAL 文件，恢复内存日志缓存（logCache）和硬状态（hardState）。
     *
     * <p>回放逻辑：
     * <ol>
     *   <li>逐条读取 WAL 帧（length + CRC32 + payload）</li>
     *   <li>对每条记录验证 CRC32；校验失败说明 WAL 尾部因崩溃损坏，停止回放
     *       （丢弃尾部损坏的记录，这是安全的，因为未通过 CRC 的记录未被 Raft 确认）</li>
     *   <li>STATE 类型记录：更新 hardState（取最新值）</li>
     *   <li>NORMAL 类型记录：仅加载 index > snapshotIndex 的条目（快照之前的已被压缩）</li>
     *   <li>回放结束后对 logCache 按 index 去重（保留最新值）并排序，
     *       处理崩溃导致的同一 index 重复写入问题</li>
     * </ol>
     *
     * <p>崩溃恢复安全性：WAL 以追加方式写入，崩溃可能导致最后一条记录不完整。
     * CRC32 校验会检测到不完整记录（因为 payload 截断导致 CRC 不匹配），
     * 回放在此处停止，丢弃未完整写入的记录。由于这些记录未被 Raft 确认，
     * 丢弃它们不违反安全性。
     *
     * @throws IOException WAL 文件读取失败时抛出
     */
    private void replayWal() throws IOException {
        Path walPath = this.dataDir.resolve(WAL_DIR).resolve(WAL_FILE);
        if (!Files.exists(walPath)) {
            return;
        }
        long snapshotIndex = currentSnapshot.getMeta().getLastIncludedIndex();
        try (DataInputStream dis = new DataInputStream(
                new BufferedInputStream(new FileInputStream(walPath.toFile())))) {
            // 使用 EOFException 驱动循环，避免 available() 在 BufferedInputStream 下不可靠
            // （available() 只返回缓冲区中的字节数，不代表文件是否到达末尾）
            while (true) {
                int length;
                try {
                    length = dis.readInt();  // 读取 payload 长度（4字节）
                } catch (EOFException eof) {
                    // 正常到达文件末尾，结束回放
                    break;
                }
                int expectedCrc = dis.readInt();  // 读取期望的 CRC32（4字节）
                byte[] payload = new byte[length];
                dis.readFully(payload);           // 读取 JSON payload（N字节）

                // CRC32 截断为 int 与写入端对称，使用掩码明确语义
                int actualCrc = (int) (computeCrc32(payload) & 0xFFFFFFFFL);
                if (actualCrc != expectedCrc) {
                    // CRC 校验失败：WAL 尾部可能因崩溃（partial write）损坏，停止回放
                    // 丢弃此条及之后的记录是安全的，因为它们未被 Raft 协议确认
                    break;
                }

                WalRecord record = mapper.readValue(payload, WalRecord.class);
                if (record.getType() == EntryType.STATE) {
                    // 硬状态记录：直接覆盖，取 WAL 中最后一条 STATE 记录作为最新状态
                    this.hardState = record.getState();
                } else if (record.getType() == EntryType.NORMAL) {
                    LogEntry entry = record.getEntry();
                    // 只加载快照之后的条目，快照之前的已被状态机消化，无需重放
                    if (entry.getIndex() > snapshotIndex) {
                        logCache.add(entry);
                    }
                }
            }
        }
        // 按 index 去重，保留最后一条（处理崩溃导致的同一 index 重复写入）
        // 使用 LinkedHashMap 保持插入顺序，后写入的覆盖先写入的（取最新值）
        Map<Long, LogEntry> deduped = new LinkedHashMap<>();
        for (LogEntry e : logCache) {
            deduped.put(e.getIndex(), e);
        }
        logCache.clear();
        logCache.addAll(deduped.values());
        // 保证 logCache 按 index 升序排列（去重后通常已有序，排序作为安全保障）
        logCache.sort(Comparator.comparingLong(LogEntry::getIndex));
    }

    /**
     * {@inheritDoc}
     *
     * <p>追加日志条目到内存缓存并同步写入 WAL 文件。
     * 每条条目独立写入一条 WalRecord，保证部分写入时 CRC 校验可检测到损坏。
     */
    @Override
    public synchronized void appendEntries(List<LogEntry> entries) {
        for (LogEntry entry : entries) {
            logCache.add(entry);
            writeWalRecord(WalRecord.ofEntry(entry));
        }
    }

    /**
     * {@inheritDoc}
     *
     * <p>在内存缓存中线性扫描匹配 index 范围。
     * 缓存按 index 升序排列，可优化为二分查找，当前实现适合教学场景。
     */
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

    /**
     * {@inheritDoc}
     *
     * <p>若内存缓存不为空，返回最后一条条目的 index；
     * 否则返回快照的 lastIncludedIndex（快照之后无日志时，lastIndex = 快照边界）。
     */
    @Override
    public synchronized long getLastIndex() {
        if (!logCache.isEmpty()) {
            return logCache.get(logCache.size() - 1).getIndex();
        }
        return currentSnapshot.getMeta().getLastIncludedIndex();
    }

    /**
     * {@inheritDoc}
     *
     * <p>先检查是否为快照边界（index == lastIncludedIndex），再在内存缓存中线性查找。
     * 若 index 既不是快照边界也不在缓存中，说明该条目已被快照截断且无法恢复，
     * 抛出 {@link StorageException}（调用方应改为发送 InstallSnapshot）。
     */
    @Override
    public synchronized long getTerm(long index) {
        // 快照边界：lastIncludedIndex 对应 lastIncludedTerm，替代被截断的日志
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

    /**
     * {@inheritDoc}
     *
     * <p>更新内存中的 hardState 并立即写入 WAL（一条 STATE 类型的 WalRecord）。
     * WAL 中可能存在多条 STATE 记录，回放时取最后一条作为最新状态。
     */
    @Override
    public synchronized void saveHardState(HardState state) {
        this.hardState = state;
        writeWalRecord(WalRecord.ofState(state));
    }

    /** {@inheritDoc} */
    @Override
    public synchronized HardState loadHardState() {
        return hardState;
    }

    /**
     * {@inheritDoc}
     *
     * <p>快照写入采用两阶段原子写，保证崩溃安全性：
     * <ol>
     *   <li>将 data 和 meta 分别写入对应的 .tmp 临时文件</li>
     *   <li>原子 rename：先将 data.tmp rename 为 data，再将 meta.tmp rename 为 meta</li>
     *   <li>以 meta 文件是否存在作为快照完整性标志：
     *       若崩溃发生在 data rename 之后、meta rename 之前，下次启动时 meta 不存在，
     *       不会加载不完整的快照</li>
     * </ol>
     *
     * <p>快照写入成功后，调用 {@link #compactLog} 截断快照之前的 WAL 条目，释放磁盘空间。
     *
     * <p>Raft 论文引用：§7 — 快照包含 lastIncludedIndex 和 lastIncludedTerm，
     * 用于替代被截断的日志，支持后续 AppendEntries 的一致性检查。
     */
    @Override
    public synchronized void saveSnapshot(Snapshot snapshot) {
        try {
            Path snapshotDir = dataDir.resolve(SNAPSHOT_DIR);
            Path metaTmp = snapshotDir.resolve(SNAPSHOT_META_FILE + ".tmp");
            Path dataTmp = snapshotDir.resolve(SNAPSHOT_DATA_FILE + ".tmp");
            Path metaPath = snapshotDir.resolve(SNAPSHOT_META_FILE);
            Path dataPath = snapshotDir.resolve(SNAPSHOT_DATA_FILE);

            // 第一阶段：写入临时文件，避免崩溃时原文件被部分覆盖
            mapper.writeValue(metaTmp.toFile(), snapshot.getMeta());
            Files.write(dataTmp, snapshot.getData());

            // 第二阶段：原子 rename
            // 先 rename data（data 不完整时 meta 尚未存在，下次启动不会加载此快照）
            Files.move(dataTmp, dataPath,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);
            // 再 rename meta（meta 存在标志快照完整，读取端以 meta 存在作为完整性标志）
            Files.move(metaTmp, metaPath,
                    StandardCopyOption.ATOMIC_MOVE,
                    StandardCopyOption.REPLACE_EXISTING);

            this.currentSnapshot = snapshot;
            // 截断快照之前的 WAL 和内存缓存，释放磁盘空间
            compactLog(snapshot.getMeta().getLastIncludedIndex());
        } catch (IOException e) {
            throw new StorageException("Failed to save snapshot", e);
        }
    }

    /**
     * 从磁盘加载快照（仅在初始化时调用）。
     *
     * <p>以 meta 文件是否存在作为快照完整性标志（与 saveSnapshot 的写入顺序对应）。
     * 若 meta 不存在，说明无快照或上次写入未完成，保持初始状态（isEmpty=true）。
     * data 文件不存在时使用空字节数组（兼容只有元数据的场景）。
     *
     * @throws IOException 文件读取失败时抛出
     */
    private void loadSnapshotFromDisk() throws IOException {
        Path metaPath = dataDir.resolve(SNAPSHOT_DIR).resolve(SNAPSHOT_META_FILE);
        Path dataPath = dataDir.resolve(SNAPSHOT_DIR).resolve(SNAPSHOT_DATA_FILE);
        if (!Files.exists(metaPath)) {
            // meta 不存在：无快照或上次写入未完成，保持初始状态
            return;
        }
        SnapshotMeta meta = mapper.readValue(metaPath.toFile(), SnapshotMeta.class);
        byte[] data = Files.exists(dataPath) ? Files.readAllBytes(dataPath) : new byte[0];
        this.currentSnapshot = new Snapshot(meta, data);
    }

    /** {@inheritDoc} */
    @Override
    public synchronized Snapshot loadSnapshot() {
        return currentSnapshot;
    }

    /**
     * 压缩 WAL 文件，删除 upToIndex（含）之前的所有日志条目。
     *
     * <p>压缩步骤：
     * <ol>
     *   <li>从内存缓存中移除 index <= upToIndex 的条目</li>
     *   <li>关闭当前 WAL 输出流</li>
     *   <li>将当前硬状态和剩余日志条目写入临时文件（current.wal.tmp）</li>
     *   <li>原子 rename 临时文件覆盖原 WAL 文件（保证原子性，崩溃时原文件仍完整）</li>
     *   <li>重新打开 WAL 文件用于后续追加写</li>
     * </ol>
     *
     * <p>崩溃安全性：rename 是原子操作（同一文件系统内），崩溃发生在 rename 之前时
     * 原 WAL 文件不受影响；崩溃发生在 rename 之后时新 WAL 文件已完整，可正常回放。
     *
     * @param upToIndex 截断边界（含），此 index 及之前的条目均被删除
     * @throws IOException 文件操作失败时抛出
     */
    private void compactLog(long upToIndex) throws IOException {
        // 从内存缓存中移除快照之前的条目（它们已被状态机消化，不再需要）
        logCache.removeIf(e -> e.getIndex() <= upToIndex);
        Path walDir = dataDir.resolve(WAL_DIR);
        Path walPath = walDir.resolve(WAL_FILE);
        Path tmpPath = walDir.resolve(WAL_FILE + ".tmp");

        // 先写临时文件，避免崩溃时 WAL 为空（若直接截断原文件，崩溃后 WAL 会损坏）
        walOutput.close();
        try (OutputStream tmp = new BufferedOutputStream(
                new FileOutputStream(tmpPath.toFile(), false))) {
            // 将当前硬状态写入新 WAL 的第一条记录（重启时恢复 term/votedFor/commitIndex）
            byte[] statePayload = mapper.writeValueAsBytes(WalRecord.ofState(hardState));
            writeRecord(tmp, statePayload);
            // 写入快照之后的所有日志条目（logCache 中已移除快照之前的条目）
            for (LogEntry entry : logCache) {
                byte[] entryPayload = mapper.writeValueAsBytes(WalRecord.ofEntry(entry));
                writeRecord(tmp, entryPayload);
            }
        }
        // 原子 rename：同一文件系统内的 rename 是原子操作
        // 若崩溃发生在 rename 之前，tmp 文件不完整但原 WAL 仍可用
        // 若崩溃发生在 rename 之后，新 WAL 已完整，可正常回放
        Files.move(tmpPath, walPath,
                StandardCopyOption.ATOMIC_MOVE,
                StandardCopyOption.REPLACE_EXISTING);
        // 重新打开 WAL 文件用于后续追加写（append=true）
        walOutput = new BufferedOutputStream(
                new FileOutputStream(walPath.toFile(), true));
    }

    /**
     * {@inheritDoc}
     *
     * <p>截断内存缓存中 index >= index 的所有条目，然后调用 {@link #compactLog}
     * 重写 WAL 文件以反映截断结果。
     *
     * <p>注意：此方法会重写整个 WAL 文件（非追加），开销较大，但保证磁盘状态与内存一致。
     * 在 Raft 中，日志截断相对少见（仅在 Follower 收到冲突条目时发生），因此此开销可接受。
     */
    @Override
    public synchronized void truncateFrom(long index) {
        // 移除内存缓存中 index 及之后的所有条目（这些条目与 Leader 日志冲突）
        logCache.removeIf(e -> e.getIndex() >= index);
        // 重写 WAL 文件，使磁盘状态与内存缓存保持一致
        try {
            compactLog(currentSnapshot.getMeta().getLastIncludedIndex());
        } catch (IOException e) {
            throw new StorageException("Failed to truncate WAL", e);
        }
    }

    /**
     * 关闭 WAL 输出流，释放文件句柄。
     *
     * <p>应在节点停止时调用，确保缓冲区中的数据被 flush 到操作系统。
     *
     * @throws IOException 关闭失败时抛出
     */
    public synchronized void close() throws IOException {
        if (walOutput != null) {
            walOutput.close();
        }
    }
} // FileStorage 类结束
