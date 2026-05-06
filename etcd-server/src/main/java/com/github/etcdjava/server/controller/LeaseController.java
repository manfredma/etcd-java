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

import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@RestController
@RequestMapping("/v3/lease")
public class LeaseController {

    @Autowired private KVStore kvStore;
    @Autowired private RaftNode raftNode;
    private final ObjectMapper mapper = new ObjectMapper();

    @PostMapping("/grant")
    public ResponseEntity<ApiResponse> grant(@RequestBody LeaseGrantRequest req) throws Exception {
        String leaseId = UUID.randomUUID().toString().replace("-", "").substring(0, 16);
        KVCommand cmd = KVCommand.leaseGrant(leaseId, req.getTtl());
        try {
            raftNode.propose(mapper.writeValueAsBytes(cmd)).get(5, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RaftException) {
                return ResponseEntity.status(307)
                    .header("X-Etcd-Leader", raftNode.getLeaderId())
                    .body(ApiResponse.error(cause.getMessage()));
            }
            return ResponseEntity.status(500).body(ApiResponse.error(cause.getMessage()));
        } catch (TimeoutException e) {
            return ResponseEntity.status(503).body(ApiResponse.error("propose timeout"));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return ResponseEntity.status(503).body(ApiResponse.error("interrupted"));
        }
        ApiResponse resp = ApiResponse.ok(buildHeader());
        resp.setLeaseId(Long.parseLong(leaseId, 16));
        resp.setTtl(req.getTtl());
        return ResponseEntity.ok(resp);
    }

    @PostMapping("/revoke")
    public ResponseEntity<ApiResponse> revoke(@RequestBody LeaseRevokeRequest req) throws Exception {
        KVCommand cmd = KVCommand.leaseRevoke(req.getLeaseId());
        try {
            raftNode.propose(mapper.writeValueAsBytes(cmd)).get(5, TimeUnit.SECONDS);
            return ResponseEntity.ok(ApiResponse.ok(buildHeader()));
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RaftException) {
                return ResponseEntity.status(307)
                    .header("X-Etcd-Leader", raftNode.getLeaderId())
                    .body(ApiResponse.error(cause.getMessage()));
            }
            return ResponseEntity.status(500).body(ApiResponse.error(cause.getMessage()));
        } catch (TimeoutException e) {
            return ResponseEntity.status(503).body(ApiResponse.error("propose timeout"));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return ResponseEntity.status(503).body(ApiResponse.error("interrupted"));
        }
    }

    @PostMapping("/keepalive")
    public ResponseEntity<ApiResponse> keepAlive(@RequestBody LeaseKeepAliveRequest req) throws Exception {
        KVCommand cmd = KVCommand.leaseKeepAlive(req.getLeaseId());
        try {
            raftNode.propose(mapper.writeValueAsBytes(cmd)).get(5, TimeUnit.SECONDS);
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RaftException) {
                return ResponseEntity.status(307)
                    .header("X-Etcd-Leader", raftNode.getLeaderId())
                    .body(ApiResponse.error(cause.getMessage()));
            }
            return ResponseEntity.status(500).body(ApiResponse.error(cause.getMessage()));
        } catch (TimeoutException e) {
            return ResponseEntity.status(503).body(ApiResponse.error("propose timeout"));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return ResponseEntity.status(503).body(ApiResponse.error("interrupted"));
        }
        // propose 成功后查询本地 TTL（最终一致性读）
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
