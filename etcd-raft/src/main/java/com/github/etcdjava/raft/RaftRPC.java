package com.github.etcdjava.raft;

import com.github.etcdjava.raft.message.*;

public interface RaftRPC {
    VoteResponse requestVote(String peerId, VoteRequest request);
    AppendEntriesResponse appendEntries(String peerId, AppendEntriesRequest request);
    InstallSnapshotResponse installSnapshot(String peerId, InstallSnapshotRequest request);
}
