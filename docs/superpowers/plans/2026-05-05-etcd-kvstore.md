# etcd-kvstore Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 实现 etcd KV 引擎，包含 MVCC 多版本存储、Watch 监听、Lease TTL 和原子事务（Txn），作为 Raft 的 StateMachine 实现。

**Architecture:** KVStore 实现 `StateMachine` 接口，接收 Raft 提交的日志（JSON 序列化的 KV 操作命令），应用到内存中的 `MVCCStore`（TreeMap + 版本链）。Watch 通过 `WatchManager` 触发等待中的长轮询请求。Lease 由 `LeaseManager` 定时检查 TTL。

**Tech Stack:** Java 8, Maven, JUnit 4, Jackson

**前置条件：** etcd-storage（Storage 接口、LogEntry）和 etcd-raft（StateMachine 接口）模块已实现

---

## 文件结构

```
etcd-kvstore/
├── pom.xml
└── src/
    ├── main/java/com/github/etcdjava/kvstore/
    │   ├── KVCommand.java            # 序列化为 LogEntry.data 的命令格式
    │   ├── CommandType.java          # 命令类型枚举
    │   ├── KeyValue.java             # KV 条目（含版本信息）
    │   ├── VersionedValue.java       # 单个版本的 value 记录
    │   ├── WatchEvent.java           # Watch 事件
    │   ├── WatchEventType.java       # PUT / DELETE
    │   ├── LeaseInfo.java            # Lease 元数据
    │   ├── TxnRequest.java           # 事务请求
    │   ├── TxnCompare.java           # 事务 Compare 条件
    │   ├── TxnOp.java                # 事务操作（Put/Get/Delete）
    │   ├── MVCCStore.java            # MVCC 存储核心
    │   ├── WatchManager.java         # Watch 注册与触发
    │   ├── LeaseManager.java         # Lease TTL 管理
    │   ├── TxnProcessor.java         # 事务处理
    │   └── KVStore.java              # 统一入口，实现 StateMachine
    └── test/java/com/github/etcdjava/kvstore/
        ├── MVCCStoreTest.java
        ├── WatchManagerTest.java
        ├── LeaseManagerTest.java
        └── TxnProcessorTest.java
```

---

### Task 1: etcd-kvstore pom.xml

**Files:**
- Create: `etcd-kvstore/pom.xml`
- Modify: `pom.xml`（父 pom 添加 module）

- [ ] **Step 1: 创建 etcd-kvstore/pom.xml**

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

    <artifactId>etcd-kvstore</artifactId>
    <name>etcd-kvstore</name>

    <dependencies>
        <dependency>
            <groupId>com.github.etcdjava</groupId>
            <artifactId>etcd-raft</artifactId>
            <version>${project.version}</version>
        </dependency>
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

- [ ] **Step 2: 父 pom.xml 添加模块**

在 `<modules>` 中添加：
```xml
<module>etcd-kvstore</module>
```

- [ ] **Step 3: 创建目录结构**

```bash
mkdir -p etcd-kvstore/src/main/java/com/github/etcdjava/kvstore
mkdir -p etcd-kvstore/src/test/java/com/github/etcdjava/kvstore
```

- [ ] **Step 4: 验证**

```bash
mvn validate -Dsort.skip=true
```

期望输出：`BUILD SUCCESS`

- [ ] **Step 5: Commit**

```bash
git add etcd-kvstore/pom.xml pom.xml
git commit -m "chore: add etcd-kvstore module"
```

---

### Task 2: 数据模型类

**Files:**
- Create: `etcd-kvstore/src/main/java/com/github/etcdjava/kvstore/CommandType.java`
- Create: `etcd-kvstore/src/main/java/com/github/etcdjava/kvstore/KVCommand.java`
- Create: `etcd-kvstore/src/main/java/com/github/etcdjava/kvstore/KeyValue.java`
- Create: `etcd-kvstore/src/main/java/com/github/etcdjava/kvstore/VersionedValue.java`
- Create: `etcd-kvstore/src/main/java/com/github/etcdjava/kvstore/WatchEventType.java`
- Create: `etcd-kvstore/src/main/java/com/github/etcdjava/kvstore/WatchEvent.java`
- Create: `etcd-kvstore/src/main/java/com/github/etcdjava/kvstore/LeaseInfo.java`
- Create: `etcd-kvstore/src/main/java/com/github/etcdjava/kvstore/TxnCompare.java`
- Create: `etcd-kvstore/src/main/java/com/github/etcdjava/kvstore/TxnOp.java`
- Create: `etcd-kvstore/src/main/java/com/github/etcdjava/kvstore/TxnRequest.java`

- [ ] **Step 1: 创建 CommandType.java**

```java
package com.github.etcdjava.kvstore;

public enum CommandType {
    PUT, DELETE, TXN,
    LEASE_GRANT, LEASE_REVOKE
}
```

- [ ] **Step 2: 创建 KVCommand.java（序列化为 LogEntry.data 的命令）**

```java
package com.github.etcdjava.kvstore;

public class KVCommand {
    private CommandType type;
    private String key;
    private String value;
    private String leaseId;       // PUT 时可关联 Lease
    private TxnRequest txn;       // type=TXN 时有值
    private long leaseTtlSeconds; // type=LEASE_GRANT 时有值

    public KVCommand() {}

    public static KVCommand put(String key, String value, String leaseId) {
        KVCommand c = new KVCommand();
        c.type = CommandType.PUT;
        c.key = key;
        c.value = value;
        c.leaseId = leaseId;
        return c;
    }

    public static KVCommand delete(String key) {
        KVCommand c = new KVCommand();
        c.type = CommandType.DELETE;
        c.key = key;
        return c;
    }

    public static KVCommand txn(TxnRequest txn) {
        KVCommand c = new KVCommand();
        c.type = CommandType.TXN;
        c.txn = txn;
        return c;
    }

    public static KVCommand leaseGrant(String leaseId, long ttlSeconds) {
        KVCommand c = new KVCommand();
        c.type = CommandType.LEASE_GRANT;
        c.leaseId = leaseId;
        c.leaseTtlSeconds = ttlSeconds;
        return c;
    }

    public static KVCommand leaseRevoke(String leaseId) {
        KVCommand c = new KVCommand();
        c.type = CommandType.LEASE_REVOKE;
        c.leaseId = leaseId;
        return c;
    }

    public CommandType getType() { return type; }
    public void setType(CommandType type) { this.type = type; }
    public String getKey() { return key; }
    public void setKey(String key) { this.key = key; }
    public String getValue() { return value; }
    public void setValue(String value) { this.value = value; }
    public String getLeaseId() { return leaseId; }
    public void setLeaseId(String leaseId) { this.leaseId = leaseId; }
    public TxnRequest getTxn() { return txn; }
    public void setTxn(TxnRequest txn) { this.txn = txn; }
    public long getLeaseTtlSeconds() { return leaseTtlSeconds; }
    public void setLeaseTtlSeconds(long v) { this.leaseTtlSeconds = v; }
}
```

- [ ] **Step 3: 创建 VersionedValue.java**

```java
package com.github.etcdjava.kvstore;

public class VersionedValue {
    private long revision;
    private String value;
    private boolean deleted;

    public VersionedValue() {}

    public VersionedValue(long revision, String value, boolean deleted) {
        this.revision = revision;
        this.value = value;
        this.deleted = deleted;
    }

    public long getRevision() { return revision; }
    public void setRevision(long revision) { this.revision = revision; }
    public String getValue() { return value; }
    public void setValue(String value) { this.value = value; }
    public boolean isDeleted() { return deleted; }
    public void setDeleted(boolean deleted) { this.deleted = deleted; }
}
```

- [ ] **Step 4: 创建 KeyValue.java（返回给客户端的 KV 结构）**

```java
package com.github.etcdjava.kvstore;

public class KeyValue {
    private String key;
    private String value;
    private long revision;
    private long createRevision;
    private long modRevision;
    private String leaseId;

    public KeyValue() {}

    public KeyValue(String key, String value, long revision, long createRevision,
                    long modRevision, String leaseId) {
        this.key = key;
        this.value = value;
        this.revision = revision;
        this.createRevision = createRevision;
        this.modRevision = modRevision;
        this.leaseId = leaseId;
    }

    public String getKey() { return key; }
    public void setKey(String key) { this.key = key; }
    public String getValue() { return value; }
    public void setValue(String value) { this.value = value; }
    public long getRevision() { return revision; }
    public void setRevision(long revision) { this.revision = revision; }
    public long getCreateRevision() { return createRevision; }
    public void setCreateRevision(long createRevision) { this.createRevision = createRevision; }
    public long getModRevision() { return modRevision; }
    public void setModRevision(long modRevision) { this.modRevision = modRevision; }
    public String getLeaseId() { return leaseId; }
    public void setLeaseId(String leaseId) { this.leaseId = leaseId; }
}
```

- [ ] **Step 5: 创建 WatchEventType.java 和 WatchEvent.java**

```java
package com.github.etcdjava.kvstore;

public enum WatchEventType { PUT, DELETE }
```

```java
package com.github.etcdjava.kvstore;

public class WatchEvent {
    private WatchEventType type;
    private KeyValue kv;       // 当前值（DELETE 时 value 为 null）
    private KeyValue prevKv;   // 变更前的值（可为 null）

    public WatchEvent() {}

    public WatchEvent(WatchEventType type, KeyValue kv, KeyValue prevKv) {
        this.type = type;
        this.kv = kv;
        this.prevKv = prevKv;
    }

    public WatchEventType getType() { return type; }
    public void setType(WatchEventType type) { this.type = type; }
    public KeyValue getKv() { return kv; }
    public void setKv(KeyValue kv) { this.kv = kv; }
    public KeyValue getPrevKv() { return prevKv; }
    public void setPrevKv(KeyValue prevKv) { this.prevKv = prevKv; }
}
```

- [ ] **Step 6: 创建 LeaseInfo.java**

```java
package com.github.etcdjava.kvstore;

import java.util.HashSet;
import java.util.Set;

public class LeaseInfo {
    private String leaseId;
    private long ttlSeconds;
    private long expireTimeMs;  // System.currentTimeMillis() + ttl * 1000
    private Set<String> keys = new HashSet<>();  // 绑定的 Key 集合

    public LeaseInfo() {}

    public LeaseInfo(String leaseId, long ttlSeconds) {
        this.leaseId = leaseId;
        this.ttlSeconds = ttlSeconds;
        this.expireTimeMs = System.currentTimeMillis() + ttlSeconds * 1000;
    }

    public long remainingTtlSeconds() {
        return Math.max(0, (expireTimeMs - System.currentTimeMillis()) / 1000);
    }

    public void keepAlive() {
        this.expireTimeMs = System.currentTimeMillis() + ttlSeconds * 1000;
    }

    public boolean isExpired() {
        return System.currentTimeMillis() >= expireTimeMs;
    }

    public String getLeaseId() { return leaseId; }
    public void setLeaseId(String leaseId) { this.leaseId = leaseId; }
    public long getTtlSeconds() { return ttlSeconds; }
    public void setTtlSeconds(long ttlSeconds) { this.ttlSeconds = ttlSeconds; }
    public long getExpireTimeMs() { return expireTimeMs; }
    public void setExpireTimeMs(long expireTimeMs) { this.expireTimeMs = expireTimeMs; }
    public Set<String> getKeys() { return keys; }
    public void setKeys(Set<String> keys) { this.keys = keys; }
}
```

- [ ] **Step 7: 创建 TxnCompare.java、TxnOp.java、TxnRequest.java**

```java
package com.github.etcdjava.kvstore;

// Compare 条件：比较 key 的某个字段
public class TxnCompare {
    public enum Field { VALUE, VERSION, CREATE_REVISION, MOD_REVISION }
    public enum Op { EQUAL, NOT_EQUAL, LESS, GREATER }

    private String key;
    private Field field;
    private Op op;
    private String value;  // field=VALUE 时使用
    private long version;  // field=VERSION/CREATE_REVISION/MOD_REVISION 时使用

    public TxnCompare() {}

    public String getKey() { return key; }
    public void setKey(String key) { this.key = key; }
    public Field getField() { return field; }
    public void setField(Field field) { this.field = field; }
    public Op getOp() { return op; }
    public void setOp(Op op) { this.op = op; }
    public String getValue() { return value; }
    public void setValue(String value) { this.value = value; }
    public long getVersion() { return version; }
    public void setVersion(long version) { this.version = version; }
}
```

```java
package com.github.etcdjava.kvstore;

// 事务中的单个操作
public class TxnOp {
    public enum OpType { PUT, GET, DELETE }

    private OpType type;
    private String key;
    private String value;
    private String leaseId;

    public TxnOp() {}

    public OpType getType() { return type; }
    public void setType(OpType type) { this.type = type; }
    public String getKey() { return key; }
    public void setKey(String key) { this.key = key; }
    public String getValue() { return value; }
    public void setValue(String value) { this.value = value; }
    public String getLeaseId() { return leaseId; }
    public void setLeaseId(String leaseId) { this.leaseId = leaseId; }
}
```

```java
package com.github.etcdjava.kvstore;

import java.util.List;

public class TxnRequest {
    private List<TxnCompare> compare;
    private List<TxnOp> success;  // compare 全部成立时执行
    private List<TxnOp> failure;  // 任一 compare 不成立时执行

    public TxnRequest() {}

    public List<TxnCompare> getCompare() { return compare; }
    public void setCompare(List<TxnCompare> compare) { this.compare = compare; }
    public List<TxnOp> getSuccess() { return success; }
    public void setSuccess(List<TxnOp> success) { this.success = success; }
    public List<TxnOp> getFailure() { return failure; }
    public void setFailure(List<TxnOp> failure) { this.failure = failure; }
}
```

- [ ] **Step 8: 编译验证**

```bash
mvn clean compile -pl etcd-storage,etcd-raft,etcd-kvstore -am -Dsort.skip=true
```

期望输出：`BUILD SUCCESS`

- [ ] **Step 9: Commit**

```bash
git add etcd-kvstore/src/main/java/
git commit -m "feat(kvstore): add data model classes"
```

---

### Task 3: MVCCStore

**Files:**
- Create: `etcd-kvstore/src/main/java/com/github/etcdjava/kvstore/MVCCStore.java`
- Create: `etcd-kvstore/src/test/java/com/github/etcdjava/kvstore/MVCCStoreTest.java`

- [ ] **Step 1: 写失败测试**

```java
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
```

- [ ] **Step 2: 运行测试（期望失败）**

```bash
mvn clean test -pl etcd-storage,etcd-raft,etcd-kvstore -am -Dsort.skip=true 2>&1 | head -20
```

期望：编译失败，`MVCCStore` 不存在

- [ ] **Step 3: 实现 MVCCStore**

```java
package com.github.etcdjava.kvstore;

import java.util.*;

public class MVCCStore {

    // Key → 版本链（按 revision 升序）
    private final TreeMap<String, List<VersionedValue>> store = new TreeMap<>();
    // Key → createRevision（Key 首次创建时的 revision）
    private final Map<String, Long> createRevisions = new HashMap<>();
    // Key → 关联的 leaseId
    private final Map<String, String> keyLeaseMap = new HashMap<>();

    private long currentRevision = 0;

    public synchronized KeyValue put(String key, String value, String leaseId) {
        currentRevision++;
        List<VersionedValue> versions = store.computeIfAbsent(key, k -> new ArrayList<>());
        versions.add(new VersionedValue(currentRevision, value, false));
        if (!createRevisions.containsKey(key)) {
            createRevisions.put(key, currentRevision);
        }
        if (leaseId != null) {
            keyLeaseMap.put(key, leaseId);
        } else {
            keyLeaseMap.remove(key);
        }
        return buildKeyValue(key, versions, leaseId);
    }

    public synchronized KeyValue delete(String key) {
        List<VersionedValue> versions = store.get(key);
        if (versions == null || versions.isEmpty()) return null;
        VersionedValue latest = versions.get(versions.size() - 1);
        if (latest.isDeleted()) return null;
        currentRevision++;
        versions.add(new VersionedValue(currentRevision, null, true));
        keyLeaseMap.remove(key);
        return new KeyValue(key, null, currentRevision,
            createRevisions.getOrDefault(key, 0L), currentRevision, null);
    }

    public synchronized KeyValue get(String key) {
        List<VersionedValue> versions = store.get(key);
        if (versions == null || versions.isEmpty()) return null;
        VersionedValue latest = versions.get(versions.size() - 1);
        if (latest.isDeleted()) return null;
        return buildKeyValue(key, versions, keyLeaseMap.get(key));
    }

    /** 查询 [rangeStart, rangeEnd) 范围内的 Key */
    public synchronized List<KeyValue> getRange(String rangeStart, String rangeEnd) {
        List<KeyValue> result = new ArrayList<>();
        NavigableMap<String, List<VersionedValue>> sub =
            store.subMap(rangeStart, true, rangeEnd, false);
        for (Map.Entry<String, List<VersionedValue>> e : sub.entrySet()) {
            VersionedValue latest = e.getValue().get(e.getValue().size() - 1);
            if (!latest.isDeleted()) {
                result.add(buildKeyValue(e.getKey(), e.getValue(), keyLeaseMap.get(e.getKey())));
            }
        }
        return result;
    }

    /** 查询指定前缀的所有 Key */
    public synchronized List<KeyValue> getByPrefix(String prefix) {
        String end = prefix.substring(0, prefix.length() - 1)
            + (char)(prefix.charAt(prefix.length() - 1) + 1);
        return getRange(prefix, end);
    }

    public synchronized long getCurrentRevision() { return currentRevision; }

    private KeyValue buildKeyValue(String key, List<VersionedValue> versions, String leaseId) {
        VersionedValue latest = versions.get(versions.size() - 1);
        long createRev = createRevisions.getOrDefault(key, latest.getRevision());
        return new KeyValue(key, latest.getValue(), currentRevision,
            createRev, latest.getRevision(), leaseId);
    }

    /** 用于快照：获取所有当前有效的 KV（序列化用） */
    public synchronized Map<String, String> getAllCurrentKV() {
        Map<String, String> result = new TreeMap<>();
        for (Map.Entry<String, List<VersionedValue>> e : store.entrySet()) {
            VersionedValue latest = e.getValue().get(e.getValue().size() - 1);
            if (!latest.isDeleted()) {
                result.put(e.getKey(), latest.getValue());
            }
        }
        return result;
    }
}
```

- [ ] **Step 4: 运行测试（期望通过）**

```bash
mvn clean test -pl etcd-storage,etcd-raft,etcd-kvstore -am -Dsort.skip=true -Dtest=MVCCStoreTest
```

期望输出：`Tests run: 6, Failures: 0, Errors: 0`

- [ ] **Step 5: Commit**

```bash
git add etcd-kvstore/src/
git commit -m "feat(kvstore): implement MVCCStore with MVCC version chain"
```

---

### Task 4: WatchManager

**Files:**
- Create: `etcd-kvstore/src/main/java/com/github/etcdjava/kvstore/WatchManager.java`
- Create: `etcd-kvstore/src/test/java/com/github/etcdjava/kvstore/WatchManagerTest.java`

- [ ] **Step 1: 写失败测试**

```java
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
```

- [ ] **Step 2: 运行测试（期望编译失败）**

```bash
mvn clean test -pl etcd-storage,etcd-raft,etcd-kvstore -am -Dsort.skip=true -Dtest=WatchManagerTest 2>&1 | head -5
```

- [ ] **Step 3: 实现 WatchManager**

```java
package com.github.etcdjava.kvstore;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

public class WatchManager {

    private static class Watcher {
        final String key;          // 精确 key 或前缀
        final boolean isPrefix;
        final long sinceRevision;
        final Consumer<List<WatchEvent>> callback;
        final List<WatchEvent> buffered = new ArrayList<>();

        Watcher(String key, boolean isPrefix, long sinceRevision,
                Consumer<List<WatchEvent>> callback) {
            this.key = key;
            this.isPrefix = isPrefix;
            this.sinceRevision = sinceRevision;
            this.callback = callback;
        }

        boolean matches(String eventKey) {
            return isPrefix ? eventKey.startsWith(key) : eventKey.equals(key);
        }
    }

    private final List<Watcher> watchers = Collections.synchronizedList(new ArrayList<>());

    public void watch(String key, long sinceRevision, Consumer<List<WatchEvent>> callback) {
        watchers.add(new Watcher(key, false, sinceRevision, callback));
    }

    public void watchPrefix(String prefix, long sinceRevision,
                            Consumer<List<WatchEvent>> callback) {
        watchers.add(new Watcher(prefix, true, sinceRevision, callback));
    }

    /** 当 key 发生变更时调用，通知所有匹配的 Watcher */
    public void notify(String key, WatchEvent event) {
        List<Watcher> toRemove = new ArrayList<>();
        synchronized (watchers) {
            for (Watcher w : watchers) {
                if (w.matches(key) && event.getKv().getRevision() > w.sinceRevision) {
                    w.callback.accept(Collections.singletonList(event));
                    toRemove.add(w);  // 触发一次后移除（Long Polling 模式：一次请求一次响应）
                }
            }
            watchers.removeAll(toRemove);
        }
    }

    /** 移除回调（Long Polling 超时时调用） */
    public void unwatch(Consumer<List<WatchEvent>> callback) {
        synchronized (watchers) {
            watchers.removeIf(w -> w.callback == callback);
        }
    }
}
```

- [ ] **Step 4: 运行测试（期望通过）**

```bash
mvn clean test -pl etcd-storage,etcd-raft,etcd-kvstore -am -Dsort.skip=true -Dtest=WatchManagerTest
```

期望输出：`Tests run: 3, Failures: 0, Errors: 0`

- [ ] **Step 5: Commit**

```bash
git add etcd-kvstore/src/
git commit -m "feat(kvstore): implement WatchManager for long-polling watch"
```

---

### Task 5: LeaseManager

**Files:**
- Create: `etcd-kvstore/src/main/java/com/github/etcdjava/kvstore/LeaseManager.java`
- Create: `etcd-kvstore/src/test/java/com/github/etcdjava/kvstore/LeaseManagerTest.java`

- [ ] **Step 1: 写失败测试**

```java
package com.github.etcdjava.kvstore;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.Assert.*;

public class LeaseManagerTest {

    private LeaseManager leaseManager;
    private List<String> expiredKeys;

    @Before
    public void setUp() {
        expiredKeys = Collections.synchronizedList(new ArrayList<>());
        leaseManager = new LeaseManager(key -> expiredKeys.add(key));
        leaseManager.start();
    }

    @After
    public void tearDown() {
        leaseManager.stop();
    }

    @Test
    public void testGrantAndGet() {
        leaseManager.grant("lease-1", 60);
        LeaseInfo info = leaseManager.get("lease-1");
        assertNotNull(info);
        assertEquals("lease-1", info.getLeaseId());
        assertTrue(info.remainingTtlSeconds() > 0);
    }

    @Test
    public void testAttachKey() {
        leaseManager.grant("lease-1", 60);
        leaseManager.attachKey("lease-1", "key1");
        LeaseInfo info = leaseManager.get("lease-1");
        assertTrue(info.getKeys().contains("key1"));
    }

    @Test
    public void testLeaseExpiry() throws Exception {
        leaseManager.grant("lease-short", 1);
        leaseManager.attachKey("lease-short", "mykey");

        Thread.sleep(2500);  // 等待 TTL 过期 + 检查间隔

        assertTrue(expiredKeys.contains("mykey"));
        assertNull(leaseManager.get("lease-short"));
    }

    @Test
    public void testRevoke() {
        leaseManager.grant("lease-1", 60);
        leaseManager.attachKey("lease-1", "key1");
        List<String> revokedKeys = leaseManager.revoke("lease-1");
        assertEquals(1, revokedKeys.size());
        assertEquals("key1", revokedKeys.get(0));
        assertNull(leaseManager.get("lease-1"));
    }

    @Test
    public void testKeepAlive() throws Exception {
        leaseManager.grant("lease-1", 2);
        Thread.sleep(1000);
        leaseManager.keepAlive("lease-1");
        Thread.sleep(1500);  // 没有 KeepAlive 的话 2s 已过期
        assertNotNull(leaseManager.get("lease-1"));  // 续约后还活着
    }
}
```

- [ ] **Step 2: 实现 LeaseManager**

```java
package com.github.etcdjava.kvstore;

import java.util.*;
import java.util.concurrent.*;
import java.util.function.Consumer;

public class LeaseManager {

    private final Map<String, LeaseInfo> leases = new ConcurrentHashMap<>();
    private final Consumer<String> onKeyExpired;  // 回调：通知 MVCCStore 删除 key
    private ScheduledExecutorService scheduler;

    public LeaseManager(Consumer<String> onKeyExpired) {
        this.onKeyExpired = onKeyExpired;
    }

    public void start() {
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "lease-checker");
            t.setDaemon(true);
            return t;
        });
        scheduler.scheduleAtFixedRate(this::checkExpiredLeases, 500, 500, TimeUnit.MILLISECONDS);
    }

    public void stop() {
        if (scheduler != null) scheduler.shutdownNow();
    }

    public void grant(String leaseId, long ttlSeconds) {
        leases.put(leaseId, new LeaseInfo(leaseId, ttlSeconds));
    }

    public void attachKey(String leaseId, String key) {
        LeaseInfo info = leases.get(leaseId);
        if (info != null) info.getKeys().add(key);
    }

    public void detachKey(String leaseId, String key) {
        LeaseInfo info = leases.get(leaseId);
        if (info != null) info.getKeys().remove(key);
    }

    public List<String> revoke(String leaseId) {
        LeaseInfo info = leases.remove(leaseId);
        if (info == null) return Collections.emptyList();
        return new ArrayList<>(info.getKeys());
    }

    public void keepAlive(String leaseId) {
        LeaseInfo info = leases.get(leaseId);
        if (info != null) info.keepAlive();
    }

    public LeaseInfo get(String leaseId) {
        return leases.get(leaseId);
    }

    private void checkExpiredLeases() {
        for (Map.Entry<String, LeaseInfo> entry : leases.entrySet()) {
            if (entry.getValue().isExpired()) {
                List<String> keys = revoke(entry.getKey());
                for (String key : keys) {
                    onKeyExpired.accept(key);
                }
            }
        }
    }

    public Map<String, LeaseInfo> getAll() {
        return Collections.unmodifiableMap(leases);
    }
}
```

- [ ] **Step 3: 运行测试（期望通过）**

```bash
mvn clean test -pl etcd-storage,etcd-raft,etcd-kvstore -am -Dsort.skip=true -Dtest=LeaseManagerTest
```

期望输出：`Tests run: 5, Failures: 0, Errors: 0`

- [ ] **Step 4: Commit**

```bash
git add etcd-kvstore/src/
git commit -m "feat(kvstore): implement LeaseManager with TTL expiry"
```

---

### Task 6: TxnProcessor

**Files:**
- Create: `etcd-kvstore/src/main/java/com/github/etcdjava/kvstore/TxnProcessor.java`
- Create: `etcd-kvstore/src/test/java/com/github/etcdjava/kvstore/TxnProcessorTest.java`

- [ ] **Step 1: 写失败测试**

```java
package com.github.etcdjava.kvstore;

import org.junit.Before;
import org.junit.Test;
import java.util.*;
import static org.junit.Assert.*;

public class TxnProcessorTest {

    private MVCCStore mvccStore;
    private TxnProcessor processor;

    @Before
    public void setUp() {
        mvccStore = new MVCCStore();
        processor = new TxnProcessor(mvccStore);
    }

    @Test
    public void testTxnSuccessPath() {
        mvccStore.put("lock", "", null);
        TxnCompare compare = new TxnCompare();
        compare.setKey("lock");
        compare.setField(TxnCompare.Field.VALUE);
        compare.setOp(TxnCompare.Op.EQUAL);
        compare.setValue("");

        TxnOp putOp = new TxnOp();
        putOp.setType(TxnOp.OpType.PUT);
        putOp.setKey("lock");
        putOp.setValue("owner1");

        TxnRequest req = new TxnRequest();
        req.setCompare(Collections.singletonList(compare));
        req.setSuccess(Collections.singletonList(putOp));
        req.setFailure(Collections.emptyList());

        boolean succeeded = processor.process(req);
        assertTrue(succeeded);
        assertEquals("owner1", mvccStore.get("lock").getValue());
    }

    @Test
    public void testTxnFailurePath() {
        mvccStore.put("lock", "owner1", null);
        TxnCompare compare = new TxnCompare();
        compare.setKey("lock");
        compare.setField(TxnCompare.Field.VALUE);
        compare.setOp(TxnCompare.Op.EQUAL);
        compare.setValue("");  // 条件不满足

        TxnOp putOp = new TxnOp();
        putOp.setType(TxnOp.OpType.PUT);
        putOp.setKey("lock");
        putOp.setValue("owner2");

        TxnRequest req = new TxnRequest();
        req.setCompare(Collections.singletonList(compare));
        req.setSuccess(Collections.singletonList(putOp));
        req.setFailure(Collections.emptyList());

        boolean succeeded = processor.process(req);
        assertFalse(succeeded);
        assertEquals("owner1", mvccStore.get("lock").getValue());  // 未被修改
    }
}
```

- [ ] **Step 2: 实现 TxnProcessor**

```java
package com.github.etcdjava.kvstore;

import java.util.List;

public class TxnProcessor {

    private final MVCCStore mvccStore;

    public TxnProcessor(MVCCStore mvccStore) {
        this.mvccStore = mvccStore;
    }

    /** 原子执行事务，返回 true 表示 success 路径执行，false 表示 failure 路径 */
    public synchronized boolean process(TxnRequest req) {
        boolean allMatch = evaluateCompares(req.getCompare());
        List<TxnOp> ops = allMatch ? req.getSuccess() : req.getFailure();
        if (ops != null) {
            for (TxnOp op : ops) {
                executeOp(op);
            }
        }
        return allMatch;
    }

    private boolean evaluateCompares(List<TxnCompare> compares) {
        if (compares == null || compares.isEmpty()) return true;
        for (TxnCompare c : compares) {
            if (!evaluate(c)) return false;
        }
        return true;
    }

    private boolean evaluate(TxnCompare c) {
        KeyValue kv = mvccStore.get(c.getKey());
        switch (c.getField()) {
            case VALUE: {
                String actual = kv != null ? kv.getValue() : "";
                return compare(actual, c.getValue(), c.getOp());
            }
            case CREATE_REVISION: {
                long actual = kv != null ? kv.getCreateRevision() : 0;
                return compare(actual, c.getVersion(), c.getOp());
            }
            case MOD_REVISION: {
                long actual = kv != null ? kv.getModRevision() : 0;
                return compare(actual, c.getVersion(), c.getOp());
            }
            case VERSION: {
                long actual = kv != null ? kv.getModRevision() : 0;
                return compare(actual, c.getVersion(), c.getOp());
            }
            default: return false;
        }
    }

    private boolean compare(String actual, String expected, TxnCompare.Op op) {
        int cmp = actual.compareTo(expected);
        return applyOp(cmp, op);
    }

    private boolean compare(long actual, long expected, TxnCompare.Op op) {
        int cmp = Long.compare(actual, expected);
        return applyOp(cmp, op);
    }

    private boolean applyOp(int cmp, TxnCompare.Op op) {
        switch (op) {
            case EQUAL: return cmp == 0;
            case NOT_EQUAL: return cmp != 0;
            case LESS: return cmp < 0;
            case GREATER: return cmp > 0;
            default: return false;
        }
    }

    private void executeOp(TxnOp op) {
        switch (op.getType()) {
            case PUT:
                mvccStore.put(op.getKey(), op.getValue(), op.getLeaseId());
                break;
            case DELETE:
                mvccStore.delete(op.getKey());
                break;
            case GET:
                // GET 操作只读，不修改状态
                break;
        }
    }
}
```

- [ ] **Step 3: 运行测试（期望通过）**

```bash
mvn clean test -pl etcd-storage,etcd-raft,etcd-kvstore -am -Dsort.skip=true -Dtest=TxnProcessorTest
```

期望输出：`Tests run: 2, Failures: 0, Errors: 0`

- [ ] **Step 4: Commit**

```bash
git add etcd-kvstore/src/
git commit -m "feat(kvstore): implement TxnProcessor for atomic compare-and-swap"
```

---

### Task 7: KVStore（StateMachine 实现）

**Files:**
- Create: `etcd-kvstore/src/main/java/com/github/etcdjava/kvstore/KVStore.java`

- [ ] **Step 1: 实现 KVStore**

```java
package com.github.etcdjava.kvstore;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.etcdjava.raft.StateMachine;
import com.github.etcdjava.storage.LogEntry;

import java.io.IOException;
import java.util.*;

public class KVStore implements StateMachine {

    private final MVCCStore mvccStore;
    private final WatchManager watchManager;
    private final LeaseManager leaseManager;
    private final TxnProcessor txnProcessor;
    private final ObjectMapper mapper;

    public KVStore() {
        this.mvccStore = new MVCCStore();
        this.watchManager = new WatchManager();
        this.leaseManager = new LeaseManager(this::onLeaseKeyExpired);
        this.txnProcessor = new TxnProcessor(mvccStore);
        this.mapper = new ObjectMapper();
        leaseManager.start();
    }

    @Override
    public void apply(LogEntry entry) {
        try {
            KVCommand cmd = mapper.readValue(entry.getData(), KVCommand.class);
            switch (cmd.getType()) {
                case PUT:
                    applyPut(cmd);
                    break;
                case DELETE:
                    applyDelete(cmd.getKey());
                    break;
                case TXN:
                    txnProcessor.process(cmd.getTxn());
                    break;
                case LEASE_GRANT:
                    leaseManager.grant(cmd.getLeaseId(), cmd.getLeaseTtlSeconds());
                    break;
                case LEASE_REVOKE:
                    List<String> revokedKeys = leaseManager.revoke(cmd.getLeaseId());
                    for (String key : revokedKeys) applyDelete(key);
                    break;
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to apply log entry", e);
        }
    }

    private void applyPut(KVCommand cmd) {
        KeyValue prev = mvccStore.get(cmd.getKey());
        KeyValue kv = mvccStore.put(cmd.getKey(), cmd.getValue(), cmd.getLeaseId());
        if (cmd.getLeaseId() != null) {
            leaseManager.attachKey(cmd.getLeaseId(), cmd.getKey());
        }
        WatchEvent event = new WatchEvent(WatchEventType.PUT, kv, prev);
        watchManager.notify(cmd.getKey(), event);
    }

    private void applyDelete(String key) {
        KeyValue prev = mvccStore.get(key);
        KeyValue deleted = mvccStore.delete(key);
        if (deleted != null) {
            WatchEvent event = new WatchEvent(WatchEventType.DELETE,
                new KeyValue(key, null, deleted.getRevision(),
                    deleted.getCreateRevision(), deleted.getModRevision(), null),
                prev);
            watchManager.notify(key, event);
        }
    }

    private void onLeaseKeyExpired(String key) {
        applyDelete(key);
    }

    @Override
    public byte[] takeSnapshot() {
        try {
            Map<String, Object> state = new HashMap<>();
            state.put("kvs", mvccStore.getAllCurrentKV());
            state.put("revision", mvccStore.getCurrentRevision());
            return mapper.writeValueAsBytes(state);
        } catch (IOException e) {
            throw new RuntimeException("Failed to take snapshot", e);
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public void applySnapshot(byte[] snapshotData) {
        try {
            Map<String, Object> state = mapper.readValue(snapshotData, Map.class);
            Map<String, String> kvs = (Map<String, String>) state.get("kvs");
            if (kvs != null) {
                for (Map.Entry<String, String> e : kvs.entrySet()) {
                    mvccStore.put(e.getKey(), e.getValue(), null);
                }
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to apply snapshot", e);
        }
    }

    // ---- 供 HTTP 层调用的查询方法 ----

    public KeyValue get(String key) {
        return mvccStore.get(key);
    }

    public List<KeyValue> getRange(String start, String end) {
        return mvccStore.getRange(start, end);
    }

    public List<KeyValue> getByPrefix(String prefix) {
        return mvccStore.getByPrefix(prefix);
    }

    public long getCurrentRevision() {
        return mvccStore.getCurrentRevision();
    }

    public WatchManager getWatchManager() {
        return watchManager;
    }

    public LeaseManager getLeaseManager() {
        return leaseManager;
    }

    public boolean processTxn(TxnRequest req) {
        return txnProcessor.process(req);
    }
}
```

- [ ] **Step 2: 编译验证**

```bash
mvn clean compile -pl etcd-storage,etcd-raft,etcd-kvstore -am -Dsort.skip=true
```

期望输出：`BUILD SUCCESS`

- [ ] **Step 3: 运行所有 kvstore 测试**

```bash
mvn clean test -pl etcd-storage,etcd-raft,etcd-kvstore -am -Dsort.skip=true
```

期望输出：`Tests run: 16, Failures: 0, Errors: 0`（各模块测试之和）

- [ ] **Step 4: Commit**

```bash
git add etcd-kvstore/src/main/java/com/github/etcdjava/kvstore/KVStore.java
git commit -m "feat(kvstore): implement KVStore as Raft StateMachine"
```

---

## 自检

**Spec 覆盖：**
- [x] MVCC：TreeMap + 版本链，currentRevision 单调递增
- [x] MVCCStore：put / get / delete / getRange / getByPrefix / getAllCurrentKV
- [x] WatchManager：watch / watchPrefix / notify / unwatch（Long Polling 模式）
- [x] LeaseManager：grant / attachKey / revoke / keepAlive / TTL 自动过期回调
- [x] TxnProcessor：Compare 条件评估 + Then/Else 原子执行
- [x] KVStore：实现 StateMachine.apply()，分发 PUT/DELETE/TXN/LEASE_GRANT/LEASE_REVOKE
- [x] KVStore：takeSnapshot / applySnapshot 支持 Raft 快照
- [x] 所有模块均有单元测试

**类型一致性：**
- `KeyValue` / `WatchEvent` / `LeaseInfo` / `TxnRequest` 在所有任务中命名一致
- `KVCommand` 的 `CommandType` 枚举与 `KVStore.apply()` 中的 switch case 完全对应
