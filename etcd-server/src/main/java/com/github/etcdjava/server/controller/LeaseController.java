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
