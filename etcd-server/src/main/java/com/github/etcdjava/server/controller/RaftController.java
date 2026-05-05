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
