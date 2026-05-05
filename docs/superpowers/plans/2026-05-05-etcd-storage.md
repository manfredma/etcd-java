# etcd-storage Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 实现 etcd-java 的持久化存储模块，包含 WAL（Write-Ahead Log）和 Snapshot（快照）功能。

**Architecture:** 顺序追加写 WAL 文件，每条记录包含长度头、CRC32 校验和 JSON 序列化内容；达到阈值时触发快照，截断旧 WAL。通过 `Storage` 接口与上层 Raft 模块解耦。

**Tech Stack:** Java 8, Maven, JUnit 4, Jackson (JSON 序列化)

---

## 文件结构

```
etcd-storage/
├── pom.xml
└── src/
    ├── main/java/com/github/etcdjava/storage/
    │   ├── Storage.java              # 存储接口
    │   ├── LogEntry.java             # 日志条目模型
    │   ├── HardState.java            # Raft 硬状态模型
    │   ├── Snapshot.java             # 快照模型
    │   ├── SnapshotMeta.java         # 快照元数据
    │   ├── EntryType.java            # 日志条目类型枚举
    │   ├── WalRecord.java            # WAL 记录（内部用）
    │   └── FileStorage.java          # Storage 接口的文件系统实现
    └── test/java/com/github/etcdjava/storage/
        ├── FileStorageTest.java      # FileStorage 单元测试
        └── WalRecoveryTest.java      # WAL 崩溃恢复测试
```

---

### Task 1: 父 pom.xml 和 etcd-storage 模块 pom

**Files:**
- Create: `pom.xml`
- Create: `etcd-storage/pom.xml`

- [ ] **Step 1: 创建父 pom.xml**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <groupId>com.github.etcdjava</groupId>
    <artifactId>etcd-java</artifactId>
    <version>1.0.0-SNAPSHOT</version>
    <packaging>pom</packaging>
    <name>etcd-java</name>

    <modules>
        <module>etcd-storage</module>
    </modules>

    <properties>
        <java.version>1.8</java.version>
        <maven.compiler.source>1.8</maven.compiler.source>
        <maven.compiler.target>1.8</maven.compiler.target>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
        <jackson.version>2.15.2</jackson.version>
        <junit.version>4.13.2</junit.version>
    </properties>

    <dependencyManagement>
        <dependencies>
            <dependency>
                <groupId>com.fasterxml.jackson.core</groupId>
                <artifactId>jackson-databind</artifactId>
                <version>${jackson.version}</version>
            </dependency>
            <dependency>
                <groupId>junit</groupId>
                <artifactId>junit</artifactId>
                <version>${junit.version}</version>
                <scope>test</scope>
            </dependency>
        </dependencies>
    </dependencyManagement>
</project>
```

- [ ] **Step 2: 创建 etcd-storage/pom.xml**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <parent>
        <groupId>com.github.etcdjava</groupId>
        <artifactId>etcd-java</artifactId>
        <version>1.0.0-SNAPSHOT</version>
    </parent>

    <artifactId>etcd-storage</artifactId>
    <name>etcd-storage</name>

    <dependencies>
        <dependency>
            <groupId>com.fasterxml.jackson.core</groupId>
            <artifactId>jackson-databind</artifactId>
        </dependency>
        <dependency>
            <groupId>junit</groupId>
            <artifactId>junit</artifactId>
        </dependency>
    </dependencies>
</project>
```

- [ ] **Step 3: 创建目录结构**

```bash
mkdir -p etcd-storage/src/main/java/com/github/etcdjava/storage
mkdir -p etcd-storage/src/test/java/com/github/etcdjava/storage
```

- [ ] **Step 4: 验证 Maven 能识别模块**

```bash
mvn validate -Dsort.skip=true
```

期望输出：`BUILD SUCCESS`

- [ ] **Step 5: Commit**

```bash
git add pom.xml etcd-storage/pom.xml
git commit -m "chore: add parent pom and etcd-storage module"
```

---

### Task 2: 数据模型类

**Files:**
- Create: `etcd-storage/src/main/java/com/github/etcdjava/storage/EntryType.java`
- Create: `etcd-storage/src/main/java/com/github/etcdjava/storage/LogEntry.java`
- Create: `etcd-storage/src/main/java/com/github/etcdjava/storage/HardState.java`
- Create: `etcd-storage/src/main/java/com/github/etcdjava/storage/SnapshotMeta.java`
- Create: `etcd-storage/src/main/java/com/github/etcdjava/storage/Snapshot.java`
- Create: `etcd-storage/src/main/java/com/github/etcdjava/storage/WalRecord.java`

- [ ] **Step 1: 创建 EntryType.java**

```java
package com.github.etcdjava.storage;

public enum EntryType {
    NORMAL,   // 普通日志条目
    STATE,    // Raft 硬状态
    CONFIG    // 集群配置变更
}
```

- [ ] **Step 2: 创建 LogEntry.java**

```java
package com.github.etcdjava.storage;

public class LogEntry {
    private long index;
    private long term;
    private EntryType type;
    private byte[] data;

    public LogEntry() {}

    public LogEntry(long index, long term, EntryType type, byte[] data) {
        this.index = index;
        this.term = term;
        this.type = type;
        this.data = data;
    }

    public long getIndex() { return index; }
    public void setIndex(long index) { this.index = index; }
    public long getTerm() { return term; }
    public void setTerm(long term) { this.term = term; }
    public EntryType getType() { return type; }
    public void setType(EntryType type) { this.type = type; }
    public byte[] getData() { return data; }
    public void setData(byte[] data) { this.data = data; }
}
```

- [ ] **Step 3: 创建 HardState.java**

```java
package com.github.etcdjava.storage;

public class HardState {
    private long currentTerm;
    private String votedFor;  // 投票给的节点 ID，未投票时为 null
    private long commitIndex;

    public HardState() {}

    public HardState(long currentTerm, String votedFor, long commitIndex) {
        this.currentTerm = currentTerm;
        this.votedFor = votedFor;
        this.commitIndex = commitIndex;
    }

    public long getCurrentTerm() { return currentTerm; }
    public void setCurrentTerm(long currentTerm) { this.currentTerm = currentTerm; }
    public String getVotedFor() { return votedFor; }
    public void setVotedFor(String votedFor) { this.votedFor = votedFor; }
    public long getCommitIndex() { return commitIndex; }
    public void setCommitIndex(long commitIndex) { this.commitIndex = commitIndex; }
}
```

- [ ] **Step 4: 创建 SnapshotMeta.java**

```java
package com.github.etcdjava.storage;

public class SnapshotMeta {
    private long lastIncludedIndex;
    private long lastIncludedTerm;

    public SnapshotMeta() {}

    public SnapshotMeta(long lastIncludedIndex, long lastIncludedTerm) {
        this.lastIncludedIndex = lastIncludedIndex;
        this.lastIncludedTerm = lastIncludedTerm;
    }

    public long getLastIncludedIndex() { return lastIncludedIndex; }
    public void setLastIncludedIndex(long lastIncludedIndex) { this.lastIncludedIndex = lastIncludedIndex; }
    public long getLastIncludedTerm() { return lastIncludedTerm; }
    public void setLastIncludedTerm(long lastIncludedTerm) { this.lastIncludedTerm = lastIncludedTerm; }
}
```

- [ ] **Step 5: 创建 Snapshot.java**

```java
package com.github.etcdjava.storage;

public class Snapshot {
    private SnapshotMeta meta;
    private byte[] data;  // KV 状态机序列化数据

    public Snapshot() {}

    public Snapshot(SnapshotMeta meta, byte[] data) {
        this.meta = meta;
        this.data = data;
    }

    public boolean isEmpty() {
        return meta == null || (meta.getLastIncludedIndex() == 0);
    }

    public SnapshotMeta getMeta() { return meta; }
    public void setMeta(SnapshotMeta meta) { this.meta = meta; }
    public byte[] getData() { return data; }
    public void setData(byte[] data) { this.data = data; }
}
```

- [ ] **Step 6: 创建 WalRecord.java（内部用）**

```java
package com.github.etcdjava.storage;

// WAL 文件中的一条记录，序列化为 JSON 后写入
class WalRecord {
    private EntryType type;
    private LogEntry entry;      // type=NORMAL 时有值
    private HardState state;     // type=STATE 时有值

    WalRecord() {}

    static WalRecord ofEntry(LogEntry entry) {
        WalRecord r = new WalRecord();
        r.type = EntryType.NORMAL;
        r.entry = entry;
        return r;
    }

    static WalRecord ofState(HardState state) {
        WalRecord r = new WalRecord();
        r.type = EntryType.STATE;
        r.state = state;
        return r;
    }

    EntryType getType() { return type; }
    void setType(EntryType type) { this.type = type; }
    LogEntry getEntry() { return entry; }
    void setEntry(LogEntry entry) { this.entry = entry; }
    HardState getState() { return state; }
    void setState(HardState state) { this.state = state; }
}
```

- [ ] **Step 7: 编译验证**

```bash
mvn clean compile -pl etcd-storage -Dsort.skip=true
```

期望输出：`BUILD SUCCESS`

- [ ] **Step 8: Commit**

```bash
git add etcd-storage/src/main/java/
git commit -m "feat(storage): add data model classes"
```

---

### Task 3: Storage 接口

**Files:**
- Create: `etcd-storage/src/main/java/com/github/etcdjava/storage/Storage.java`

- [ ] **Step 1: 创建 Storage.java**

```java
package com.github.etcdjava.storage;

import java.util.List;

public interface Storage {

    /**
     * 追加日志条目到 WAL
     */
    void appendEntries(List<LogEntry> entries);

    /**
     * 查询 [fromIndex, toIndex) 范围内的日志条目（左闭右开）
     */
    List<LogEntry> getEntries(long fromIndex, long toIndex);

    /**
     * 获取最后一条日志的 index，无日志时返回快照的 lastIncludedIndex
     */
    long getLastIndex();

    /**
     * 获取指定 index 对应的 term，index 在快照范围内时返回 lastIncludedTerm
     */
    long getTerm(long index);

    /**
     * 持久化 Raft 硬状态（currentTerm + votedFor + commitIndex）
     */
    void saveHardState(HardState state);

    /**
     * 加载 Raft 硬状态，首次启动时返回初始状态（term=0, votedFor=null, commitIndex=0）
     */
    HardState loadHardState();

    /**
     * 保存快照，同时截断快照之前的 WAL 日志
     */
    void saveSnapshot(Snapshot snapshot);

    /**
     * 加载最新快照，无快照时返回 isEmpty()=true 的 Snapshot
     */
    Snapshot loadSnapshot();

    /**
     * 截断 index 之后（含）的所有日志条目（用于日志回滚）
     */
    void truncateFrom(long index);
}
```

- [ ] **Step 2: 编译验证**

```bash
mvn clean compile -pl etcd-storage -Dsort.skip=true
```

期望输出：`BUILD SUCCESS`

- [ ] **Step 3: Commit**

```bash
git add etcd-storage/src/main/java/com/github/etcdjava/storage/Storage.java
git commit -m "feat(storage): add Storage interface"
```

---

### Task 4: FileStorage 实现 — 构造与初始化

**Files:**
- Create: `etcd-storage/src/main/java/com/github/etcdjava/storage/FileStorage.java`

- [ ] **Step 1: 创建 FileStorage.java 骨架**

```java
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
```

- [ ] **Step 2: 添加 WAL 写入方法**

在 `FileStorage` 类中继续添加：

```java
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
```

- [ ] **Step 3: 添加 WAL 回放方法**

```java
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
```

- [ ] **Step 4: 添加 StorageException**

在 `FileStorage.java` 同包下创建 `StorageException.java`：

```java
package com.github.etcdjava.storage;

public class StorageException extends RuntimeException {
    public StorageException(String message, Throwable cause) {
        super(message, cause);
    }
    public StorageException(String message) {
        super(message);
    }
}
```

- [ ] **Step 5: 编译验证**

```bash
mvn clean compile -pl etcd-storage -Dsort.skip=true
```

期望输出：`BUILD SUCCESS`

---

### Task 5: FileStorage 实现 — 接口方法

**Files:**
- Modify: `etcd-storage/src/main/java/com/github/etcdjava/storage/FileStorage.java`

- [ ] **Step 1: 实现 appendEntries**

在 `FileStorage` 类中添加：

```java
    @Override
    public void appendEntries(List<LogEntry> entries) {
        for (LogEntry entry : entries) {
            logCache.add(entry);
            writeWalRecord(WalRecord.ofEntry(entry));
        }
    }
```

- [ ] **Step 2: 实现 getEntries**

```java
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
```

- [ ] **Step 3: 实现 getLastIndex 和 getTerm**

```java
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
```

- [ ] **Step 4: 实现 saveHardState 和 loadHardState**

```java
    @Override
    public void saveHardState(HardState state) {
        this.hardState = state;
        writeWalRecord(WalRecord.ofState(state));
    }

    @Override
    public HardState loadHardState() {
        return hardState;
    }
```

- [ ] **Step 5: 实现 saveSnapshot 和 loadSnapshot**

```java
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
```

- [ ] **Step 6: 实现 truncateFrom**

```java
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
```

- [ ] **Step 7: 编译验证**

```bash
mvn clean compile -pl etcd-storage -Dsort.skip=true
```

期望输出：`BUILD SUCCESS`

- [ ] **Step 8: Commit**

```bash
git add etcd-storage/src/main/java/
git commit -m "feat(storage): implement FileStorage with WAL and snapshot"
```

---

### Task 6: FileStorage 单元测试

**Files:**
- Create: `etcd-storage/src/test/java/com/github/etcdjava/storage/FileStorageTest.java`

- [ ] **Step 1: 写测试 — 基础写入和读取**

```java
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
```

- [ ] **Step 2: 运行测试（期望通过）**

```bash
mvn clean test -pl etcd-storage -Dsort.skip=true
```

期望输出：`Tests run: 5, Failures: 0, Errors: 0`

---

### Task 7: WAL 崩溃恢复测试

**Files:**
- Create: `etcd-storage/src/test/java/com/github/etcdjava/storage/WalRecoveryTest.java`

- [ ] **Step 1: 写恢复测试**

```java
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
```

- [ ] **Step 2: 运行所有测试**

```bash
mvn clean test -pl etcd-storage -Dsort.skip=true
```

期望输出：`Tests run: 8, Failures: 0, Errors: 0`

- [ ] **Step 3: Commit**

```bash
git add etcd-storage/src/test/
git commit -m "test(storage): add FileStorage and WAL recovery tests"
```

---

## 自检

**Spec 覆盖：**
- [x] WAL 顺序追加写，含长度头 + CRC32 校验
- [x] WAL Entry 类型：NORMAL / STATE / CONFIG
- [x] Snapshot 保存/加载（meta + data 分离）
- [x] 快照触发后截断旧 WAL（compactLog）
- [x] Storage 接口（appendEntries / getEntries / getLastIndex / getTerm / saveHardState / loadHardState / saveSnapshot / loadSnapshot / truncateFrom）
- [x] 崩溃恢复：WAL 回放，CRC 损坏时停止
- [x] 单元测试：基础读写、硬状态、恢复、快照、截断

**类型一致性：**
- `LogEntry`, `HardState`, `Snapshot`, `SnapshotMeta`, `WalRecord`, `EntryType` 在所有任务中命名一致
- `Storage` 接口方法签名与 `FileStorage` 实现完全对应
