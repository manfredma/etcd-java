package com.github.etcdjava.server.controller;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.etcdjava.kvstore.*;
import com.github.etcdjava.raft.RaftException;
import com.github.etcdjava.raft.RaftNode;
import com.github.etcdjava.raft.RaftState;
import com.github.etcdjava.server.dto.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@RestController
@RequestMapping("/v3/kv")
public class KVController {

    @Autowired private KVStore kvStore;
    @Autowired private RaftNode raftNode;
    private final ObjectMapper mapper = new ObjectMapper();

    @PutMapping("/put")
    public ResponseEntity<ApiResponse> put(@RequestBody PutRequest req) throws Exception {
        KVCommand cmd = KVCommand.put(req.getKey(), req.getValue(), req.getLeaseId());
        return proposeAndRespond(mapper.writeValueAsBytes(cmd));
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
        KVCommand cmd = KVCommand.delete(req.getKey());
        return proposeAndRespond(mapper.writeValueAsBytes(cmd));
    }

    @PostMapping("/txn")
    public ResponseEntity<ApiResponse> txn(@RequestBody TxnRequest req) throws Exception {
        KVCommand cmd = KVCommand.txn(req);
        // 事务通过 Raft 日志异步执行，客户端通过后续 range 查询确认结果
        // succeeded 字段表示命令已提交到 Raft，不代表 compare 条件成立
        return proposeAndRespond(mapper.writeValueAsBytes(cmd));
    }

    /**
     * 提交命令到 Raft 并等待结果（最多 5 秒）。
     * propose() 返回 CompletableFuture，非 Leader 时抛出 RaftException。
     */
    private ResponseEntity<ApiResponse> proposeAndRespond(byte[] cmdBytes) {
        try {
            raftNode.propose(cmdBytes).get(5, TimeUnit.SECONDS);
            return ResponseEntity.ok(ApiResponse.ok(buildHeader()));
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RaftException) {
                // 非 Leader：返回 307 让客户端重定向到 Leader
                return ResponseEntity.status(307)
                    .header("X-Etcd-Leader", raftNode.getLeaderId())
                    .body(ApiResponse.error(cause.getMessage()));
            }
            return ResponseEntity.status(500).body(ApiResponse.error(cause.getMessage()));
        } catch (TimeoutException e) {
            return ResponseEntity.status(503).body(ApiResponse.error("propose timeout: no quorum"));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return ResponseEntity.status(503).body(ApiResponse.error("interrupted"));
        }
    }

    private ResponseHeader buildHeader() {
        return new ResponseHeader("etcd-java-cluster", raftNode.getNodeId(),
            kvStore.getCurrentRevision(), raftNode.getCurrentTerm());
    }
}
