# etcd-java 设计文档

**日期：** 2026-05-05  
**目标：** 用 Java 实现一个 etcd，学习/教学目的，代码清晰易读  
**技术栈：** Java 8 + Maven + Spring Boot + HTTP/REST(JSON)

---

## 1. 项目目标与范围

### 目标
- 深度理解 etcd 核心机制：Raft 共识、MVCC 存储、Watch、Lease
- 代码清晰优先，每个模块独立可理解
- 支持 3 节点集群部署，可演示分布式一致性

### 功能范围
- KV 基础操作（Put / Get / Delete / Range）
- Watch 机制（监听 Key 变化，HTTP Long Polling）
- Lease / TTL（Key 过期自动删除）
- MVCC 多版本（每次写入保留历史版本，支持 revision 查询）
- 事务 Txn（Compare-And-Swap 原子操作）
- Web UI（内嵌管理页面，可视化集群状态和 KV 操作）

### 不在范围内
- 完整的 etcd v3 gRPC API 兼容
- 生产级性能优化
- 用户认证 / TLS

---

## 2. 架构概览

### 单体分层架构

```
HTTP API 层 (etcd-server)
        ↓
KV 引擎层 (etcd-kvstore)
        ↓
Raft 共识层 (etcd-raft)
        ↓
WAL 存储层 (etcd-storage)
```

层间通过 Java 接口通信，严格单向依赖，不跨层调用。

### Maven 模块结构

```
etcd-java/
├── pom.xml                      # 父 pom（dependencyManagement）
├── etcd-raft/                   # Raft 共识模块
├── etcd-storage/                # WAL + Snapshot 持久化模块
├── etcd-kvstore/                # KV 引擎（MVCC、Lease、Watch、Txn）
├── etcd-server/                 # HTTP API 层（Spring Boot）
└── etcd-client/                 # Java 客户端 SDK（演示和集成测试）
```

**依赖关系（单向）：**
```
etcd-server → etcd-kvstore → etcd-raft → etcd-storage
etcd-client → etcd-server（仅测试依赖）
```

---

## 3. Raft 模块（etcd-raft）

### 核心类结构

```
RaftNode              # 节点主体：状态机驱动，持有所有 Raft 状态
├── RaftState         # 枚举：FOLLOWER / CANDIDATE / LEADER
├── RaftLog           # 日志管理：追加、提交、匹配检查
├── RaftConfig        # 节点配置：nodeId、peers、超时配置
└── RaftRPC           # 网络通信接口（HTTP/JSON 实现）
```

### 核心消息类型

```
VoteRequest / VoteResponse          # Leader 选举
AppendEntries / AppendResponse      # 日志复制（心跳复用空消息）
InstallSnapshot / SnapshotResponse  # 快照传输
```

### 关键机制

| 机制 | 实现方式 |
|------|---------|
| 选举超时 | 随机 150-300ms，`ScheduledExecutorService` 驱动 |
| 心跳间隔 | 固定 50ms，Leader 定期发送空 AppendEntries |
| 日志提交 | 超过半数节点确认后推进 `commitIndex` |
| 状态机接口 | `StateMachine.apply(LogEntry)`，KV 引擎实现此接口 |

### 线程模型

- **单一事件循环线程**：处理所有状态转换，避免并发竞争
- **独立网络线程池**：处理 HTTP 请求/响应，结果回调到事件循环

### 核心接口

```java
public interface StateMachine {
    void apply(LogEntry entry);
    byte[] takeSnapshot();
    void applySnapshot(byte[] snapshot);
}

public interface RaftRPC {
    VoteResponse requestVote(String peerId, VoteRequest request);
    AppendResponse appendEntries(String peerId, AppendEntries request);
    void installSnapshot(String peerId, InstallSnapshot request);
}
```

---

## 4. 存储模块（etcd-storage）

### WAL 文件格式

```
WAL 文件（顺序追加写）：
┌─────────────────────────────────────────┐
│ [4字节长度][4字节CRC32][N字节Entry JSON] │  ← 每条记录
└─────────────────────────────────────────┘

Entry 类型：
├── ENTRY_TYPE_NORMAL   # 普通日志条目（index + term + data）
├── ENTRY_TYPE_STATE    # Raft 硬状态（currentTerm + votedFor + commitIndex）
└── ENTRY_TYPE_CONFIG   # 集群配置变更
```

### Snapshot 文件结构

```
data/
├── wal/
│   ├── 0000000000000001.wal
│   └── 0000000000000002.wal
└── snapshot/
    ├── snapshot.meta    # 元数据（lastIncludedIndex、lastIncludedTerm）
    └── snapshot.data    # KV 全量数据（JSON 序列化）
```

### 快照触发条件

- WAL 文件超过 64MB，或
- 日志条目超过 10000 条

触发后：保存快照 → 截断旧 WAL → 释放磁盘空间

### 核心接口

```java
public interface Storage {
    void appendEntries(List<LogEntry> entries);
    List<LogEntry> getEntries(long fromIndex, long toIndex);
    HardState loadHardState();
    void saveHardState(HardState state);
    Snapshot loadSnapshot();
    void saveSnapshot(Snapshot snapshot);
}
```

---

## 5. KV 引擎模块（etcd-kvstore）

### MVCC 存储结构

```java
// 内存索引（有序，支持范围查询）
TreeMap<String, List<VersionedValue>> store;

class VersionedValue {
    long revision;     // 全局单调递增版本号
    byte[] value;
    boolean deleted;
}

// 全局版本号
long currentRevision;   // 每次写操作 +1
long compactRevision;   // 压缩基准，之前的历史版本可清理
```

### 核心组件

```
KVStore               # 统一入口，实现 StateMachine 接口
├── MVCCStore         # MVCC 多版本存储，TreeMap + 版本链
├── WatchManager      # Watch 注册/触发，Key → List<Watcher> 映射
├── LeaseManager      # Lease TTL 管理，ScheduledExecutor 驱动过期
└── TxnProcessor      # 事务处理（Compare → Then/Else 原子执行）
```

### Watch 实现（HTTP Long Polling）

1. 客户端发起 GET `/v3/watch?key=xxx&revision=N`，请求挂起
2. 有事件时立即响应（返回变更事件列表）
3. 超时（30s）返回空响应，客户端重新发起请求

### Lease 生命周期

```
创建 Lease（TTL=60s）→ 获得 leaseId
    ↓
Key 绑定 leaseId（Put 时指定）
    ↓
客户端定期 KeepAlive（建议每 TTL/3 秒一次）
    ↓
TTL 到期 → LeaseManager 批量删除关联 Key → 触发 Watch 事件
```

### 事务（Txn）格式

```json
{
  "compare": [{"key": "lock", "field": "value", "op": "=", "value": ""}],
  "success": [{"requestPut": {"key": "lock", "value": "owner1"}}],
  "failure": [{"requestRange": {"key": "lock"}}]
}
```

在单线程内原子执行 Compare + Then/Else，无需额外锁。

---

## 6. HTTP API 层（etcd-server）

### REST 接口

```
KV 操作：
  PUT    /v3/kv/put              # 写入 Key，可附带 leaseId
  POST   /v3/kv/range            # 查询（单 Key 或前缀范围）
  POST   /v3/kv/deleterange      # 删除（单 Key 或范围）
  POST   /v3/kv/txn              # 事务（Compare-And-Swap）

Watch：
  GET    /v3/watch               # Long Polling，?key=xxx&revision=N

Lease：
  POST   /v3/lease/grant         # 创建 Lease（指定 TTL 秒数）
  POST   /v3/lease/revoke        # 撤销 Lease（关联 Key 一并删除）
  POST   /v3/lease/keepalive     # 续约心跳
  POST   /v3/lease/timetolive    # 查询剩余 TTL

集群：
  GET    /v3/cluster/members     # 查询集群成员列表和状态

Raft 内部（节点间通信）：
  POST   /raft/vote              # 投票请求
  POST   /raft/appendentries     # 日志复制 / 心跳
  POST   /raft/snapshot          # 快照传输

Web UI：
  GET    /ui                     # 管理页面入口
  GET    /ui/**                  # 静态资源
```

### 统一响应格式

```json
{
  "header": {"clusterId": 1, "memberId": 1, "revision": 42, "raftTerm": 3},
  "kvs": [...],
  "error": {"code": 3, "message": "key not found"}
}
```

### 启动配置（application.properties）

```properties
server.port=2379
etcd.node-id=1
etcd.peers=1:localhost:2379,2:localhost:2380,3:localhost:2381
etcd.data-dir=./data/node1
etcd.election-timeout-min=150
etcd.election-timeout-max=300
etcd.heartbeat-interval=50
etcd.snapshot-threshold=10000
```

### 多节点启动示例

```bash
# 节点 1
java -jar etcd-server.jar --server.port=2379 --etcd.node-id=1

# 节点 2
java -jar etcd-server.jar --server.port=2380 --etcd.node-id=2

# 节点 3
java -jar etcd-server.jar --server.port=2381 --etcd.node-id=3
```

---

## 7. Web UI（内嵌管理页面）

**访问地址：** `http://localhost:2379/ui`  
**实现方式：** 纯 HTML + Vanilla JS，内嵌在 `etcd-server/src/main/resources/static/`，无构建步骤，无第三方 JS 依赖。

### 页面功能

| 页面 | 功能描述 |
|------|---------|
| **KV 浏览** | Put / Get / Delete / Range 查询，支持前缀搜索，展示 Key/Value/Revision 列表 |
| **Watch** | 输入 Key，实时展示变更事件流（Long Polling 自动轮询刷新） |
| **Lease** | 创建 Lease、查看 TTL 倒计时、手动撤销 |
| **集群状态** | 展示各节点角色（Leader/Follower/Candidate）、currentTerm、commitIndex |

### 技术实现

- 原生 `fetch` API 调用后端 REST 接口
- `setInterval` 每 2s 轮询集群状态
- Watch 页面用 Long Polling 循环：请求完成后立即发起下一次请求

---

## 8. 错误处理

### 错误码

| 错误码 | 含义 |
|--------|------|
| 0 | 成功 |
| 3 | Key 不存在 |
| 5 | 请求转发到非 Leader 节点 |
| 6 | Lease 不存在或已过期 |
| 7 | 事务 Compare 条件不满足 |

### 各层错误策略

- **Raft 层**：非 Leader 节点收到写请求，返回 Leader 地址，客户端自动重定向
- **存储层**：WAL 写入失败立即抛出异常（不允许静默丢失数据）
- **KV 层**：业务错误（Key 不存在、Lease 过期等）返回明确错误码
- **HTTP 层**：未捕获异常返回 500，附带错误信息

---

## 9. 测试策略

### 单元测试

| 模块 | 测试重点 |
|------|---------|
| etcd-raft | 用内存网络模拟节点通信，测试选举、日志复制、Leader 宕机恢复、日志回滚 |
| etcd-storage | WAL 写入/崩溃恢复、快照保存/加载、CRC 校验 |
| etcd-kvstore | MVCC 版本链、Watch 触发时序、Lease TTL 过期、Txn 原子性 |

### 集成测试（etcd-client 模块）

启动 3 节点集群，验证：
- 基本 KV CRUD
- Watch 事件触发
- Lease 自动过期
- Leader 宕机后重新选举，数据不丢失
- 网络分区恢复后日志一致性

### Raft 关键测试场景

1. Leader 宕机后 Follower 重新选举（新 Leader 产生）
2. 网络分区：少数派节点无法产生新 Leader，多数派正常服务
3. 分区恢复：少数派追赶日志，数据最终一致
4. 日志回滚：Follower 日志比 Leader 多时，正确截断

---

## 10. 开发顺序建议

1. **etcd-storage**：WAL + Snapshot（基础，无依赖）
2. **etcd-raft**：Raft 核心（依赖 storage）
3. **etcd-kvstore**：KV 引擎（依赖 raft，实现 StateMachine）
4. **etcd-server**：HTTP API（依赖 kvstore，串联所有模块）
5. **Web UI**：静态页面（依赖 server API）
6. **etcd-client**：SDK + 集成测试（端到端验证）
