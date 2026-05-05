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
