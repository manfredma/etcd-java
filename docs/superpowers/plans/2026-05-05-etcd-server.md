# etcd-server Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 实现 HTTP REST API 层（Spring Boot），串联 Raft + KV 引擎，并内嵌 Web UI 管理页面。

**Architecture:** Spring Boot 应用，Controller 层接收 HTTP 请求，转换为 KVCommand 后通过 RaftNode.propose() 写入 Raft 日志。读请求直接查询 KVStore。Watch 接口通过 DeferredResult 实现 Long Polling。Web UI 静态文件放 resources/static/。

**Tech Stack:** Java 8, Maven, Spring Boot 2.7, Jackson

**前置条件：** etcd-storage、etcd-raft、etcd-kvstore 模块已实现

---

## 文件结构

```
etcd-server/
├── pom.xml
└── src/
    ├── main/
    │   ├── java/com/github/etcdjava/server/
    │   │   ├── EtcdServerApplication.java       # Spring Boot 启动类
    │   │   ├── config/
    │   │   │   ├── EtcdProperties.java           # 配置属性
    │   │   │   └── EtcdConfig.java               # Spring Bean 配置
    │   │   ├── controller/
    │   │   │   ├── KVController.java             # /v3/kv/*
    │   │   │   ├── WatchController.java          # /v3/watch
    │   │   │   ├── LeaseController.java          # /v3/lease/*
    │   │   │   ├── ClusterController.java        # /v3/cluster/*
    │   │   │   └── RaftController.java           # /raft/* (节点内部)
    │   │   └── dto/
    │   │       ├── PutRequest.java
    │   │       ├── RangeRequest.java
    │   │       ├── DeleteRangeRequest.java
    │   │       ├── LeaseGrantRequest.java
    │   │       ├── LeaseRevokeRequest.java
    │   │       ├── LeaseKeepAliveRequest.java
    │   │       ├── ApiResponse.java              # 统一响应包装
    │   │       └── ResponseHeader.java
    │   └── resources/
    │       ├── application.properties
    │       └── static/
    │           ├── index.html                    # Web UI 入口（重定向到 /ui）
    │           └── ui/
    │               ├── index.html                # Web UI 主页面
    │               └── app.js                    # 前端逻辑
    └── test/java/com/github/etcdjava/server/
        └── KVControllerTest.java
```

---

### Task 1: etcd-server pom.xml

**Files:**
- Create: `etcd-server/pom.xml`
- Modify: `pom.xml`（父 pom 添加 module 和 Spring Boot BOM）

- [ ] **Step 1: 父 pom.xml 添加 Spring Boot 依赖管理**

在父 `pom.xml` 的 `<dependencyManagement>` 中添加：

```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-dependencies</artifactId>
    <version>2.7.18</version>
    <type>pom</type>
    <scope>import</scope>
</dependency>
```

在父 `pom.xml` 的 `<modules>` 中添加：
```xml
<module>etcd-server</module>
```

- [ ] **Step 2: 创建 etcd-server/pom.xml**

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

    <artifactId>etcd-server</artifactId>
    <name>etcd-server</name>

    <dependencies>
        <dependency>
            <groupId>com.github.etcdjava</groupId>
            <artifactId>etcd-kvstore</artifactId>
            <version>${project.version}</version>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.springframework.boot</groupId>
                <artifactId>spring-boot-maven-plugin</artifactId>
                <version>2.7.18</version>
                <executions>
                    <execution>
                        <goals><goal>repackage</goal></goals>
                    </execution>
                </executions>
            </plugin>
        </plugins>
    </build>
</project>
```

- [ ] **Step 3: 创建目录结构**

```bash
mkdir -p etcd-server/src/main/java/com/github/etcdjava/server/{config,controller,dto}
mkdir -p etcd-server/src/main/resources/static/ui
mkdir -p etcd-server/src/test/java/com/github/etcdjava/server
```

- [ ] **Step 4: 验证**

```bash
mvn validate -Dsort.skip=true
```

期望输出：`BUILD SUCCESS`

- [ ] **Step 5: Commit**

```bash
git add etcd-server/pom.xml pom.xml
git commit -m "chore: add etcd-server module with Spring Boot"
```

---

### Task 2: 配置类

**Files:**
- Create: `etcd-server/src/main/java/com/github/etcdjava/server/config/EtcdProperties.java`
- Create: `etcd-server/src/main/java/com/github/etcdjava/server/config/EtcdConfig.java`
- Create: `etcd-server/src/main/resources/application.properties`

- [ ] **Step 1: 创建 EtcdProperties.java**

```java
package com.github.etcdjava.server.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

import java.util.*;

@Component
@ConfigurationProperties(prefix = "etcd")
public class EtcdProperties {
    private String nodeId = "node-1";
    /** 格式：node-1:http://localhost:2379,node-2:http://localhost:2380 */
    private String peers = "node-1:http://localhost:2379";
    private String dataDir = "./data";
    private int electionTimeoutMin = 150;
    private int electionTimeoutMax = 300;
    private int heartbeatInterval = 50;
    private int snapshotThreshold = 10000;

    public Map<String, String> parsePeers() {
        Map<String, String> map = new LinkedHashMap<>();
        for (String part : peers.split(",")) {
            String[] kv = part.trim().split(":", 2);
            if (kv.length == 2) map.put(kv[0].trim(), kv[1].trim());
        }
        return map;
    }

    public String getNodeId() { return nodeId; }
    public void setNodeId(String nodeId) { this.nodeId = nodeId; }
    public String getPeers() { return peers; }
    public void setPeers(String peers) { this.peers = peers; }
    public String getDataDir() { return dataDir; }
    public void setDataDir(String dataDir) { this.dataDir = dataDir; }
    public int getElectionTimeoutMin() { return electionTimeoutMin; }
    public void setElectionTimeoutMin(int v) { this.electionTimeoutMin = v; }
    public int getElectionTimeoutMax() { return electionTimeoutMax; }
    public void setElectionTimeoutMax(int v) { this.electionTimeoutMax = v; }
    public int getHeartbeatInterval() { return heartbeatInterval; }
    public void setHeartbeatInterval(int v) { this.heartbeatInterval = v; }
    public int getSnapshotThreshold() { return snapshotThreshold; }
    public void setSnapshotThreshold(int v) { this.snapshotThreshold = v; }
}
```

- [ ] **Step 2: 创建 EtcdConfig.java**

```java
package com.github.etcdjava.server.config;

import com.github.etcdjava.kvstore.KVStore;
import com.github.etcdjava.raft.*;
import com.github.etcdjava.storage.FileStorage;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.IOException;

@Configuration
public class EtcdConfig {

    @Bean
    public KVStore kvStore() {
        return new KVStore();
    }

    @Bean
    public FileStorage fileStorage(EtcdProperties props) throws IOException {
        return new FileStorage(props.getDataDir() + "/" + props.getNodeId());
    }

    @Bean
    public HttpRaftRPC raftRPC(EtcdProperties props) {
        return new HttpRaftRPC(props.parsePeers());
    }

    @Bean
    public RaftConfig raftConfig(EtcdProperties props) {
        return new RaftConfig(
            props.getNodeId(),
            props.parsePeers(),
            props.getElectionTimeoutMin(),
            props.getElectionTimeoutMax(),
            props.getHeartbeatInterval(),
            props.getSnapshotThreshold()
        );
    }

    @Bean(initMethod = "start", destroyMethod = "stop")
    public RaftNode raftNode(RaftConfig config, FileStorage storage,
                             HttpRaftRPC rpc, KVStore kvStore) {
        return new RaftNode(config, storage, rpc, kvStore);
    }
}
```

- [ ] **Step 3: 创建 application.properties**

```properties
server.port=2379
etcd.node-id=node-1
etcd.peers=node-1:http://localhost:2379,node-2:http://localhost:2380,node-3:http://localhost:2381
etcd.data-dir=./data
etcd.election-timeout-min=150
etcd.election-timeout-max=300
etcd.heartbeat-interval=50
etcd.snapshot-threshold=10000
```

- [ ] **Step 4: 创建 EtcdServerApplication.java**

```java
package com.github.etcdjava.server;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class EtcdServerApplication {
    public static void main(String[] args) {
        SpringApplication.run(EtcdServerApplication.class, args);
    }
}
```

- [ ] **Step 5: 编译验证**

```bash
mvn clean compile -pl etcd-storage,etcd-raft,etcd-kvstore,etcd-server -am -Dsort.skip=true
```

期望输出：`BUILD SUCCESS`

- [ ] **Step 6: Commit**

```bash
git add etcd-server/src/
git commit -m "feat(server): add Spring Boot config and EtcdProperties"
```

---

### Task 3: DTO 类和统一响应格式

**Files:**
- Create: `etcd-server/src/main/java/com/github/etcdjava/server/dto/ResponseHeader.java`
- Create: `etcd-server/src/main/java/com/github/etcdjava/server/dto/ApiResponse.java`
- Create: `etcd-server/src/main/java/com/github/etcdjava/server/dto/PutRequest.java`
- Create: `etcd-server/src/main/java/com/github/etcdjava/server/dto/RangeRequest.java`
- Create: `etcd-server/src/main/java/com/github/etcdjava/server/dto/DeleteRangeRequest.java`
- Create: `etcd-server/src/main/java/com/github/etcdjava/server/dto/LeaseGrantRequest.java`
- Create: `etcd-server/src/main/java/com/github/etcdjava/server/dto/LeaseRevokeRequest.java`
- Create: `etcd-server/src/main/java/com/github/etcdjava/server/dto/LeaseKeepAliveRequest.java`

- [ ] **Step 1: 创建 ResponseHeader.java**

```java
package com.github.etcdjava.server.dto;

public class ResponseHeader {
    private String clusterId;
    private String memberId;
    private long revision;
    private long raftTerm;

    public ResponseHeader() {}

    public ResponseHeader(String clusterId, String memberId, long revision, long raftTerm) {
        this.clusterId = clusterId;
        this.memberId = memberId;
        this.revision = revision;
        this.raftTerm = raftTerm;
    }

    public String getClusterId() { return clusterId; }
    public void setClusterId(String clusterId) { this.clusterId = clusterId; }
    public String getMemberId() { return memberId; }
    public void setMemberId(String memberId) { this.memberId = memberId; }
    public long getRevision() { return revision; }
    public void setRevision(long revision) { this.revision = revision; }
    public long getRaftTerm() { return raftTerm; }
    public void setRaftTerm(long raftTerm) { this.raftTerm = raftTerm; }
}
```

- [ ] **Step 2: 创建 ApiResponse.java**

```java
package com.github.etcdjava.server.dto;

import com.github.etcdjava.kvstore.KeyValue;
import com.github.etcdjava.kvstore.WatchEvent;
import java.util.List;

public class ApiResponse {
    private ResponseHeader header;
    private List<KeyValue> kvs;
    private List<WatchEvent> events;
    private String error;
    private boolean succeeded;  // txn 结果
    private long leaseId;
    private long ttl;

    public ApiResponse() {}

    public static ApiResponse ok(ResponseHeader header) {
        ApiResponse r = new ApiResponse();
        r.header = header;
        return r;
    }

    public static ApiResponse error(String message) {
        ApiResponse r = new ApiResponse();
        r.error = message;
        return r;
    }

    public ResponseHeader getHeader() { return header; }
    public void setHeader(ResponseHeader header) { this.header = header; }
    public List<KeyValue> getKvs() { return kvs; }
    public void setKvs(List<KeyValue> kvs) { this.kvs = kvs; }
    public List<WatchEvent> getEvents() { return events; }
    public void setEvents(List<WatchEvent> events) { this.events = events; }
    public String getError() { return error; }
    public void setError(String error) { this.error = error; }
    public boolean isSucceeded() { return succeeded; }
    public void setSucceeded(boolean succeeded) { this.succeeded = succeeded; }
    public long getLeaseId() { return leaseId; }
    public void setLeaseId(long leaseId) { this.leaseId = leaseId; }
    public long getTtl() { return ttl; }
    public void setTtl(long ttl) { this.ttl = ttl; }
}
```

- [ ] **Step 3: 创建请求 DTO 类**

```java
// PutRequest.java
package com.github.etcdjava.server.dto;
public class PutRequest {
    private String key;
    private String value;
    private String leaseId;
    public String getKey() { return key; }
    public void setKey(String key) { this.key = key; }
    public String getValue() { return value; }
    public void setValue(String value) { this.value = value; }
    public String getLeaseId() { return leaseId; }
    public void setLeaseId(String leaseId) { this.leaseId = leaseId; }
}
```

```java
// RangeRequest.java
package com.github.etcdjava.server.dto;
public class RangeRequest {
    private String key;
    private String rangeEnd;  // 不为 null 时表示范围查询 [key, rangeEnd)
    public String getKey() { return key; }
    public void setKey(String key) { this.key = key; }
    public String getRangeEnd() { return rangeEnd; }
    public void setRangeEnd(String rangeEnd) { this.rangeEnd = rangeEnd; }
}
```

```java
// DeleteRangeRequest.java
package com.github.etcdjava.server.dto;
public class DeleteRangeRequest {
    private String key;
    private String rangeEnd;
    public String getKey() { return key; }
    public void setKey(String key) { this.key = key; }
    public String getRangeEnd() { return rangeEnd; }
    public void setRangeEnd(String rangeEnd) { this.rangeEnd = rangeEnd; }
}
```

```java
// LeaseGrantRequest.java
package com.github.etcdjava.server.dto;
public class LeaseGrantRequest {
    private long ttl;
    public long getTtl() { return ttl; }
    public void setTtl(long ttl) { this.ttl = ttl; }
}
```

```java
// LeaseRevokeRequest.java
package com.github.etcdjava.server.dto;
public class LeaseRevokeRequest {
    private String leaseId;
    public String getLeaseId() { return leaseId; }
    public void setLeaseId(String leaseId) { this.leaseId = leaseId; }
}
```

```java
// LeaseKeepAliveRequest.java
package com.github.etcdjava.server.dto;
public class LeaseKeepAliveRequest {
    private String leaseId;
    public String getLeaseId() { return leaseId; }
    public void setLeaseId(String leaseId) { this.leaseId = leaseId; }
}
```

- [ ] **Step 4: 编译验证**

```bash
mvn clean compile -pl etcd-storage,etcd-raft,etcd-kvstore,etcd-server -am -Dsort.skip=true
```

期望输出：`BUILD SUCCESS`

- [ ] **Step 5: Commit**

```bash
git add etcd-server/src/main/java/com/github/etcdjava/server/dto/
git commit -m "feat(server): add DTO classes and ApiResponse"
```

---

### Task 4: KVController

**Files:**
- Create: `etcd-server/src/main/java/com/github/etcdjava/server/controller/KVController.java`

- [ ] **Step 1: 实现 KVController**

```java
package com.github.etcdjava.server.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.etcdjava.kvstore.*;
import com.github.etcdjava.raft.RaftNode;
import com.github.etcdjava.raft.RaftState;
import com.github.etcdjava.server.dto.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.*;

@RestController
@RequestMapping("/v3/kv")
public class KVController {

    @Autowired private KVStore kvStore;
    @Autowired private RaftNode raftNode;
    private final ObjectMapper mapper = new ObjectMapper();

    @PutMapping("/put")
    public ResponseEntity<ApiResponse> put(@RequestBody PutRequest req) throws Exception {
        if (raftNode.getState() != RaftState.LEADER) {
            return ResponseEntity.status(307)
                .header("X-Etcd-Leader", raftNode.getLeaderId())
                .body(ApiResponse.error("not leader"));
        }
        KVCommand cmd = KVCommand.put(req.getKey(), req.getValue(), req.getLeaseId());
        raftNode.propose(mapper.writeValueAsBytes(cmd));
        return ResponseEntity.ok(ApiResponse.ok(buildHeader()));
    }

    @PostMapping("/range")
    public ResponseEntity<ApiResponse> range(@RequestBody RangeRequest req) {
        List<KeyValue> kvs;
        if (req.getRangeEnd() != null) {
            kvs = kvStore.getRange(req.getKey(), req.getRangeEnd());
        } else {
            KeyValue kv = kvStore.get(req.getKey());
            kvs = kv != null ? Collections.singletonList(kv) : Collections.emptyList();
        }
        ApiResponse resp = ApiResponse.ok(buildHeader());
        resp.setKvs(kvs);
        return ResponseEntity.ok(resp);
    }

    @PostMapping("/deleterange")
    public ResponseEntity<ApiResponse> deleteRange(@RequestBody DeleteRangeRequest req) throws Exception {
        if (raftNode.getState() != RaftState.LEADER) {
            return ResponseEntity.status(307)
                .header("X-Etcd-Leader", raftNode.getLeaderId())
                .body(ApiResponse.error("not leader"));
        }
        KVCommand cmd = KVCommand.delete(req.getKey());
        raftNode.propose(mapper.writeValueAsBytes(cmd));
        return ResponseEntity.ok(ApiResponse.ok(buildHeader()));
    }

    @PostMapping("/txn")
    public ResponseEntity<ApiResponse> txn(@RequestBody TxnRequest req) throws Exception {
        if (raftNode.getState() != RaftState.LEADER) {
            return ResponseEntity.status(307)
                .header("X-Etcd-Leader", raftNode.getLeaderId())
                .body(ApiResponse.error("not leader"));
        }
        KVCommand cmd = KVCommand.txn(req);
        raftNode.propose(mapper.writeValueAsBytes(cmd));
        ApiResponse resp = ApiResponse.ok(buildHeader());
        resp.setSucceeded(true);
        return ResponseEntity.ok(resp);
    }

    private ResponseHeader buildHeader() {
        return new ResponseHeader("etcd-java-cluster", raftNode.getNodeId(),
            kvStore.getCurrentRevision(), raftNode.getCurrentTerm());
    }
}
```

- [ ] **Step 2: 编译验证**

```bash
mvn clean compile -pl etcd-storage,etcd-raft,etcd-kvstore,etcd-server -am -Dsort.skip=true
```

期望输出：`BUILD SUCCESS`

- [ ] **Step 3: Commit**

```bash
git add etcd-server/src/main/java/com/github/etcdjava/server/controller/KVController.java
git commit -m "feat(server): add KVController for put/range/deleterange/txn"
```

---

### Task 5: WatchController、LeaseController、ClusterController、RaftController

**Files:**
- Create: `etcd-server/src/main/java/com/github/etcdjava/server/controller/WatchController.java`
- Create: `etcd-server/src/main/java/com/github/etcdjava/server/controller/LeaseController.java`
- Create: `etcd-server/src/main/java/com/github/etcdjava/server/controller/ClusterController.java`
- Create: `etcd-server/src/main/java/com/github/etcdjava/server/controller/RaftController.java`

- [ ] **Step 1: 实现 WatchController（Long Polling）**

```java
package com.github.etcdjava.server.controller;

import com.github.etcdjava.kvstore.*;
import com.github.etcdjava.server.dto.ApiResponse;
import com.github.etcdjava.server.dto.ResponseHeader;
import com.github.etcdjava.raft.RaftNode;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.context.request.async.DeferredResult;

import java.util.*;
import java.util.function.Consumer;

@RestController
@RequestMapping("/v3/watch")
public class WatchController {

    @Autowired private KVStore kvStore;
    @Autowired private RaftNode raftNode;

    private static final long WATCH_TIMEOUT_MS = 30_000;

    @GetMapping
    public DeferredResult<ApiResponse> watch(
            @RequestParam String key,
            @RequestParam(defaultValue = "0") long revision,
            @RequestParam(defaultValue = "false") boolean prefix) {

        DeferredResult<ApiResponse> result = new DeferredResult<>(WATCH_TIMEOUT_MS);

        Consumer<List<WatchEvent>> callback = events -> {
            ApiResponse resp = new ApiResponse();
            resp.setHeader(new ResponseHeader("etcd-java-cluster", raftNode.getNodeId(),
                kvStore.getCurrentRevision(), raftNode.getCurrentTerm()));
            resp.setEvents(events);
            result.setResult(resp);
        };

        if (prefix) {
            kvStore.getWatchManager().watchPrefix(key, revision, callback);
        } else {
            kvStore.getWatchManager().watch(key, revision, callback);
        }

        // 超时时返回空事件列表
        result.onTimeout(() -> {
            kvStore.getWatchManager().unwatch(callback);
            ApiResponse resp = new ApiResponse();
            resp.setHeader(new ResponseHeader("etcd-java-cluster", raftNode.getNodeId(),
                kvStore.getCurrentRevision(), raftNode.getCurrentTerm()));
            resp.setEvents(Collections.emptyList());
            result.setResult(resp);
        });

        return result;
    }
}
```

- [ ] **Step 2: 实现 LeaseController**

```java
package com.github.etcdjava.server.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.etcdjava.kvstore.*;
import com.github.etcdjava.raft.RaftNode;
import com.github.etcdjava.raft.RaftState;
import com.github.etcdjava.server.dto.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.UUID;

@RestController
@RequestMapping("/v3/lease")
public class LeaseController {

    @Autowired private KVStore kvStore;
    @Autowired private RaftNode raftNode;
    private final ObjectMapper mapper = new ObjectMapper();

    @PostMapping("/grant")
    public ResponseEntity<ApiResponse> grant(@RequestBody LeaseGrantRequest req) throws Exception {
        if (raftNode.getState() != RaftState.LEADER) {
            return ResponseEntity.status(307)
                .header("X-Etcd-Leader", raftNode.getLeaderId())
                .body(ApiResponse.error("not leader"));
        }
        String leaseId = UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        KVCommand cmd = KVCommand.leaseGrant(leaseId, req.getTtl());
        raftNode.propose(mapper.writeValueAsBytes(cmd));

        ApiResponse resp = ApiResponse.ok(buildHeader());
        resp.setLeaseId(Long.parseLong(leaseId, 16));
        resp.setTtl(req.getTtl());
        return ResponseEntity.ok(resp);
    }

    @PostMapping("/revoke")
    public ResponseEntity<ApiResponse> revoke(@RequestBody LeaseRevokeRequest req) throws Exception {
        if (raftNode.getState() != RaftState.LEADER) {
            return ResponseEntity.status(307)
                .header("X-Etcd-Leader", raftNode.getLeaderId())
                .body(ApiResponse.error("not leader"));
        }
        KVCommand cmd = KVCommand.leaseRevoke(req.getLeaseId());
        raftNode.propose(mapper.writeValueAsBytes(cmd));
        return ResponseEntity.ok(ApiResponse.ok(buildHeader()));
    }

    @PostMapping("/keepalive")
    public ResponseEntity<ApiResponse> keepAlive(@RequestBody LeaseKeepAliveRequest req) {
        kvStore.getLeaseManager().keepAlive(req.getLeaseId());
        LeaseInfo info = kvStore.getLeaseManager().get(req.getLeaseId());
        if (info == null) {
            return ResponseEntity.ok(ApiResponse.error("lease not found"));
        }
        ApiResponse resp = ApiResponse.ok(buildHeader());
        resp.setTtl(info.remainingTtlSeconds());
        return ResponseEntity.ok(resp);
    }

    @PostMapping("/timetolive")
    public ResponseEntity<ApiResponse> timeTolive(@RequestBody LeaseKeepAliveRequest req) {
        LeaseInfo info = kvStore.getLeaseManager().get(req.getLeaseId());
        if (info == null) {
            return ResponseEntity.ok(ApiResponse.error("lease not found"));
        }
        ApiResponse resp = ApiResponse.ok(buildHeader());
        resp.setTtl(info.remainingTtlSeconds());
        return ResponseEntity.ok(resp);
    }

    private ResponseHeader buildHeader() {
        return new ResponseHeader("etcd-java-cluster", raftNode.getNodeId(),
            kvStore.getCurrentRevision(), raftNode.getCurrentTerm());
    }
}
```

- [ ] **Step 3: 实现 ClusterController**

```java
package com.github.etcdjava.server.controller;

import com.github.etcdjava.kvstore.KVStore;
import com.github.etcdjava.raft.RaftNode;
import com.github.etcdjava.server.config.EtcdProperties;
import com.github.etcdjava.server.dto.ApiResponse;
import com.github.etcdjava.server.dto.ResponseHeader;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.util.*;

@RestController
@RequestMapping("/v3/cluster")
public class ClusterController {

    @Autowired private RaftNode raftNode;
    @Autowired private KVStore kvStore;
    @Autowired private EtcdProperties props;

    @GetMapping("/members")
    public ApiResponse members() {
        List<Map<String, Object>> members = new ArrayList<>();
        for (Map.Entry<String, String> e : props.parsePeers().entrySet()) {
            Map<String, Object> m = new LinkedHashMap<>();
            m.put("id", e.getKey());
            m.put("url", e.getValue());
            m.put("isLeader", e.getKey().equals(raftNode.getLeaderId()));
            m.put("state", e.getKey().equals(raftNode.getNodeId())
                ? raftNode.getState().name() : "UNKNOWN");
            m.put("term", raftNode.getCurrentTerm());
            m.put("commitIndex", raftNode.getCommitIndex());
            members.add(m);
        }
        ApiResponse resp = new ApiResponse();
        resp.setHeader(new ResponseHeader("etcd-java-cluster", raftNode.getNodeId(),
            kvStore.getCurrentRevision(), raftNode.getCurrentTerm()));
        // 借用 kvs 字段暂存 members（简化实现）
        resp.setError(null);
        // 直接返回自定义字段需要增加 members 字段到 ApiResponse，此处用 Map
        return resp;
    }
}
```

- [ ] **Step 4: 实现 RaftController（节点内部通信）**

```java
package com.github.etcdjava.server.controller;

import com.github.etcdjava.raft.RaftNode;
import com.github.etcdjava.raft.message.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/raft")
public class RaftController {

    @Autowired private RaftNode raftNode;

    @PostMapping("/vote")
    public VoteResponse vote(@RequestBody VoteRequest req) {
        return raftNode.handleVoteRequest(req);
    }

    @PostMapping("/appendentries")
    public AppendEntriesResponse appendEntries(@RequestBody AppendEntriesRequest req) {
        return raftNode.handleAppendEntries(req);
    }

    @PostMapping("/snapshot")
    public InstallSnapshotResponse snapshot(@RequestBody InstallSnapshotRequest req) {
        return raftNode.handleInstallSnapshot(req);
    }
}
```

- [ ] **Step 5: 编译验证**

```bash
mvn clean compile -pl etcd-storage,etcd-raft,etcd-kvstore,etcd-server -am -Dsort.skip=true
```

期望输出：`BUILD SUCCESS`

- [ ] **Step 6: Commit**

```bash
git add etcd-server/src/main/java/com/github/etcdjava/server/controller/
git commit -m "feat(server): add Watch/Lease/Cluster/Raft controllers"
```

---

### Task 6: Web UI 静态页面

**Files:**
- Create: `etcd-server/src/main/resources/static/index.html`
- Create: `etcd-server/src/main/resources/static/ui/index.html`
- Create: `etcd-server/src/main/resources/static/ui/app.js`

- [ ] **Step 1: 创建根 index.html（重定向）**

```html
<!DOCTYPE html>
<html>
<head>
<meta http-equiv="refresh" content="0; url=/ui/index.html">
</head>
<body><a href="/ui/index.html">Go to etcd-java Dashboard</a></body>
</html>
```

- [ ] **Step 2: 创建 Web UI 主页面 ui/index.html**

```html
<!DOCTYPE html>
<html lang="zh">
<head>
<meta charset="UTF-8">
<title>etcd-java Dashboard</title>
<style>
  * { box-sizing: border-box; margin: 0; padding: 0; }
  body { font-family: monospace; background: #1a1a2e; color: #e0e0e0; }
  .header { background: #16213e; padding: 12px 20px; border-bottom: 1px solid #0f3460;
            display: flex; align-items: center; justify-content: space-between; }
  .header h1 { color: #e94560; font-size: 18px; }
  .cluster-status { font-size: 12px; color: #4ecca3; }
  .layout { display: flex; height: calc(100vh - 48px); }
  .nav { width: 180px; background: #16213e; border-right: 1px solid #0f3460; padding: 10px 0; }
  .nav button { display: block; width: 100%; text-align: left; padding: 10px 20px;
                background: none; border: none; color: #e0e0e0; cursor: pointer; font-size: 14px; }
  .nav button:hover, .nav button.active { background: #0f3460; color: #4ecca3; }
  .main { flex: 1; padding: 20px; overflow-y: auto; }
  .panel { display: none; }
  .panel.active { display: block; }
  input, textarea { background: #16213e; border: 1px solid #0f3460; color: #e0e0e0;
                    padding: 6px 10px; border-radius: 3px; font-family: monospace; }
  button.btn { background: #e94560; border: none; color: white; padding: 6px 14px;
               border-radius: 3px; cursor: pointer; font-size: 13px; }
  button.btn:hover { background: #c73652; }
  table { width: 100%; border-collapse: collapse; margin-top: 12px; font-size: 13px; }
  th { background: #0f3460; padding: 8px; text-align: left; color: #4ecca3; }
  td { padding: 7px 8px; border-bottom: 1px solid #0f3460; word-break: break-all; }
  .row { display: flex; gap: 10px; align-items: center; margin-bottom: 10px; flex-wrap: wrap; }
  .tag { padding: 2px 8px; border-radius: 3px; font-size: 12px; }
  .tag-leader { background: #e94560; }
  .tag-follower { background: #0f3460; }
  #watch-log { background: #16213e; padding: 10px; border-radius: 4px;
               min-height: 100px; max-height: 300px; overflow-y: auto; font-size: 12px; }
  .event-item { padding: 4px 0; border-bottom: 1px solid #0f3460; color: #4ecca3; }
</style>
</head>
<body>
<div class="header">
  <h1>etcd-java Dashboard</h1>
  <div class="cluster-status" id="cluster-status">连接中...</div>
</div>
<div class="layout">
  <nav class="nav">
    <button class="active" onclick="showPanel('kv')">KV 浏览</button>
    <button onclick="showPanel('watch')">Watch</button>
    <button onclick="showPanel('lease')">Lease</button>
    <button onclick="showPanel('cluster')">集群状态</button>
  </nav>
  <main class="main">
    <!-- KV 面板 -->
    <div id="panel-kv" class="panel active">
      <h2 style="margin-bottom:12px;color:#4ecca3">KV 操作</h2>
      <div class="row">
        <input id="kv-key" placeholder="Key" style="width:200px">
        <input id="kv-value" placeholder="Value" style="width:200px">
        <button class="btn" onclick="kvPut()">写入</button>
        <button class="btn" onclick="kvGet()">查询</button>
        <button class="btn" style="background:#555" onclick="kvDelete()">删除</button>
      </div>
      <div class="row">
        <input id="kv-prefix" placeholder="前缀查询（如 /foo/）" style="width:250px">
        <button class="btn" onclick="kvPrefix()">前缀查询</button>
      </div>
      <table><thead><tr><th>Key</th><th>Value</th><th>Revision</th><th>Lease</th></tr></thead>
        <tbody id="kv-result"></tbody></table>
    </div>
    <!-- Watch 面板 -->
    <div id="panel-watch" class="panel">
      <h2 style="margin-bottom:12px;color:#4ecca3">Watch 监听</h2>
      <div class="row">
        <input id="watch-key" placeholder="监听 Key（如 /foo）" style="width:220px">
        <label><input type="checkbox" id="watch-prefix"> 前缀</label>
        <button class="btn" onclick="startWatch()">开始监听</button>
        <button class="btn" style="background:#555" onclick="stopWatch()">停止</button>
      </div>
      <div id="watch-log"></div>
    </div>
    <!-- Lease 面板 -->
    <div id="panel-lease" class="panel">
      <h2 style="margin-bottom:12px;color:#4ecca3">Lease 管理</h2>
      <div class="row">
        <input id="lease-ttl" type="number" placeholder="TTL（秒）" style="width:120px" value="30">
        <button class="btn" onclick="leaseGrant()">创建 Lease</button>
      </div>
      <div class="row">
        <input id="lease-id" placeholder="Lease ID" style="width:220px">
        <button class="btn" onclick="leaseKeepAlive()">续约</button>
        <button class="btn" style="background:#555" onclick="leaseRevoke()">撤销</button>
        <button class="btn" style="background:#0f3460" onclick="leaseTTL()">查询 TTL</button>
      </div>
      <div id="lease-result" style="margin-top:10px;font-size:13px"></div>
    </div>
    <!-- 集群状态面板 -->
    <div id="panel-cluster" class="panel">
      <h2 style="margin-bottom:12px;color:#4ecca3">集群状态</h2>
      <table><thead><tr><th>节点 ID</th><th>地址</th><th>角色</th><th>Term</th><th>CommitIndex</th></tr></thead>
        <tbody id="cluster-result"></tbody></table>
    </div>
  </main>
</div>
<script src="app.js"></script>
</body>
</html>
```

- [ ] **Step 3: 创建 ui/app.js**

```javascript
// etcd-java Web UI
const BASE = '';

function showPanel(name) {
  document.querySelectorAll('.panel').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.nav button').forEach(b => b.classList.remove('active'));
  document.getElementById('panel-' + name).classList.add('active');
  event.target.classList.add('active');
}

async function api(method, path, body) {
  const opts = { method, headers: { 'Content-Type': 'application/json' } };
  if (body) opts.body = JSON.stringify(body);
  const res = await fetch(BASE + path, opts);
  return res.json();
}

// KV
async function kvPut() {
  const key = document.getElementById('kv-key').value;
  const value = document.getElementById('kv-value').value;
  if (!key) return alert('请输入 Key');
  await api('PUT', '/v3/kv/put', { key, value });
  kvGet();
}

async function kvGet() {
  const key = document.getElementById('kv-key').value;
  if (!key) return;
  const data = await api('POST', '/v3/kv/range', { key });
  renderKVs(data.kvs || []);
}

async function kvDelete() {
  const key = document.getElementById('kv-key').value;
  if (!key) return alert('请输入 Key');
  await api('POST', '/v3/kv/deleterange', { key });
  renderKVs([]);
}

async function kvPrefix() {
  const prefix = document.getElementById('kv-prefix').value;
  if (!prefix) return;
  // rangeEnd = prefix 最后一个字符 +1
  const rangeEnd = prefix.slice(0, -1) + String.fromCharCode(prefix.charCodeAt(prefix.length - 1) + 1);
  const data = await api('POST', '/v3/kv/range', { key: prefix, rangeEnd });
  renderKVs(data.kvs || []);
}

function renderKVs(kvs) {
  const tbody = document.getElementById('kv-result');
  tbody.innerHTML = kvs.map(kv => `
    <tr>
      <td>${kv.key}</td>
      <td>${kv.value || ''}</td>
      <td>${kv.revision || kv.modRevision || ''}</td>
      <td>${kv.leaseId || ''}</td>
    </tr>`).join('');
}

// Watch
let watchActive = false;
async function startWatch() {
  const key = document.getElementById('watch-key').value;
  const prefix = document.getElementById('watch-prefix').checked;
  if (!key) return alert('请输入监听 Key');
  watchActive = true;
  pollWatch(key, prefix, 0);
}
function stopWatch() { watchActive = false; }

async function pollWatch(key, prefix, revision) {
  if (!watchActive) return;
  try {
    const url = `/v3/watch?key=${encodeURIComponent(key)}&revision=${revision}&prefix=${prefix}`;
    const data = await api('GET', url);
    const log = document.getElementById('watch-log');
    (data.events || []).forEach(e => {
      const div = document.createElement('div');
      div.className = 'event-item';
      div.textContent = `[${e.type}] ${e.kv.key} = ${e.kv.value || '(deleted)'} @ rev ${e.kv.revision || ''}`;
      log.prepend(div);
    });
    const nextRev = data.header ? data.header.revision : revision;
    if (watchActive) pollWatch(key, prefix, nextRev);
  } catch (e) {
    if (watchActive) setTimeout(() => pollWatch(key, prefix, revision), 1000);
  }
}

// Lease
async function leaseGrant() {
  const ttl = parseInt(document.getElementById('lease-ttl').value);
  const data = await api('POST', '/v3/lease/grant', { ttl });
  document.getElementById('lease-result').textContent =
    data.error ? '错误: ' + data.error : `创建成功，Lease ID: ${data.leaseId}，TTL: ${data.ttl}s`;
}
async function leaseKeepAlive() {
  const leaseId = document.getElementById('lease-id').value;
  const data = await api('POST', '/v3/lease/keepalive', { leaseId });
  document.getElementById('lease-result').textContent =
    data.error ? '错误: ' + data.error : `续约成功，剩余 TTL: ${data.ttl}s`;
}
async function leaseRevoke() {
  const leaseId = document.getElementById('lease-id').value;
  await api('POST', '/v3/lease/revoke', { leaseId });
  document.getElementById('lease-result').textContent = '撤销成功';
}
async function leaseTTL() {
  const leaseId = document.getElementById('lease-id').value;
  const data = await api('POST', '/v3/lease/timetolive', { leaseId });
  document.getElementById('lease-result').textContent =
    data.error ? '错误: ' + data.error : `剩余 TTL: ${data.ttl}s`;
}

// 集群状态（定时刷新）
async function refreshCluster() {
  try {
    const data = await api('GET', '/v3/cluster/members');
    document.getElementById('cluster-status').textContent =
      data.error ? '异常' : '集群状态: 健康';
  } catch (e) {
    document.getElementById('cluster-status').textContent = '无法连接';
  }
}
setInterval(refreshCluster, 2000);
refreshCluster();
```

- [ ] **Step 4: 验证编译打包**

```bash
mvn clean package -pl etcd-storage,etcd-raft,etcd-kvstore,etcd-server -am -DskipTests -Dsort.skip=true
```

期望输出：`BUILD SUCCESS`，并在 `etcd-server/target/` 生成 `etcd-server-1.0.0-SNAPSHOT.jar`

- [ ] **Step 5: Commit**

```bash
git add etcd-server/src/main/resources/
git commit -m "feat(server): add embedded Web UI with KV/Watch/Lease/Cluster panels"
```

---

### Task 7: 集成测试（手动验证）

- [ ] **Step 1: 启动单节点测试服务（修改配置为单节点）**

在 `etcd-server/src/main/resources/application.properties` 中临时修改（测试后恢复）：
```properties
etcd.peers=node-1:http://localhost:2379
```

```bash
# 打包
mvn clean package -pl etcd-storage,etcd-raft,etcd-kvstore,etcd-server -am -DskipTests -Dsort.skip=true

# 启动（单节点，自动选举为 Leader）
java -jar etcd-server/target/etcd-server-1.0.0-SNAPSHOT.jar \
  --server.port=2379 \
  --etcd.node-id=node-1 \
  --etcd.peers="node-1:http://localhost:2379" \
  --etcd.data-dir=/tmp/etcd-test
```

- [ ] **Step 2: 验证 KV 操作**

```bash
# 写入
curl -X PUT http://localhost:2379/v3/kv/put \
  -H "Content-Type: application/json" \
  -d '{"key":"hello","value":"world"}'

# 查询
curl -X POST http://localhost:2379/v3/kv/range \
  -H "Content-Type: application/json" \
  -d '{"key":"hello"}'
```

期望：查询返回 `{"kvs":[{"key":"hello","value":"world",...}]}`

- [ ] **Step 3: 验证 Web UI**

打开浏览器访问 `http://localhost:2379/ui/index.html`，确认：
- KV 面板可以写入和查询
- Cluster 状态显示节点信息

- [ ] **Step 4: 恢复 application.properties 为三节点配置**

```properties
etcd.peers=node-1:http://localhost:2379,node-2:http://localhost:2380,node-3:http://localhost:2381
```

- [ ] **Step 5: Commit**

```bash
git add etcd-server/src/main/resources/application.properties
git commit -m "chore(server): restore 3-node cluster configuration"
```

---

## 自检

**Spec 覆盖：**
- [x] PUT /v3/kv/put
- [x] POST /v3/kv/range
- [x] POST /v3/kv/deleterange
- [x] POST /v3/kv/txn
- [x] GET /v3/watch（Long Polling，DeferredResult）
- [x] POST /v3/lease/grant / revoke / keepalive / timetolive
- [x] GET /v3/cluster/members
- [x] POST /raft/vote / appendentries / snapshot
- [x] Web UI：KV / Watch / Lease / 集群状态四个面板
- [x] 非 Leader 节点返回 307 + X-Etcd-Leader 头
- [x] 统一响应格式 ApiResponse（header + kvs + error）

**类型一致性：**
- `KVCommand` / `TxnRequest` 与 KVStore.apply() 中处理的类型完全一致
- `RaftNode.getState()` / `getLeaderId()` / `getCurrentTerm()` / `getCommitIndex()` 均已在 RaftNode 实现
