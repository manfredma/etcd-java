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
        resp.setError(null);
        return resp;
    }
}
