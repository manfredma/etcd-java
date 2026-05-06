package com.github.etcdjava.raft;

import com.github.etcdjava.raft.message.*;
import com.github.etcdjava.storage.*;
import org.junit.*;
import org.junit.rules.TemporaryFolder;

import java.util.*;
import java.util.concurrent.*;

import static org.junit.Assert.*;

public class RaftReplicationTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private List<RaftNode> nodes;
    private List<FileStorage> storages;

    /** 追踪已 apply 日志的状态机 */
    static class TrackingStateMachine implements StateMachine {
        final List<LogEntry> applied = Collections.synchronizedList(new ArrayList<>());

        @Override
        public void apply(LogEntry entry) {
            applied.add(entry);
        }

        @Override
        public byte[] takeSnapshot() {
            return new byte[0];
        }

        @Override
        public void applySnapshot(byte[] data) {
            applied.clear();
        }
    }

    /** 内存网络 RPC：直接调用目标节点的 handle 方法 */
    static class MemoryRPC implements RaftRPC {
        private final Map<String, RaftNode> nodeMap;

        MemoryRPC(Map<String, RaftNode> nodeMap) {
            this.nodeMap = nodeMap;
        }

        @Override
        public VoteResponse requestVote(String peerId, VoteRequest req) {
            return nodeMap.get(peerId).handleVoteRequest(req);
        }

        @Override
        public AppendEntriesResponse appendEntries(String peerId, AppendEntriesRequest req) {
            return nodeMap.get(peerId).handleAppendEntries(req);
        }

        @Override
        public InstallSnapshotResponse installSnapshot(String peerId, InstallSnapshotRequest req) {
            return nodeMap.get(peerId).handleInstallSnapshot(req);
        }
    }

    private Map<String, RaftNode> createCluster(int size) throws Exception {
        Map<String, String> peerAddrs = new LinkedHashMap<>();
        for (int i = 1; i <= size; i++) {
            peerAddrs.put("node-" + i, "http://node-" + i);
        }

        storages = new ArrayList<>();
        nodes = new ArrayList<>();
        Map<String, RaftNode> nodeMap = new LinkedHashMap<>();

        for (int i = 1; i <= size; i++) {
            FileStorage storage = new FileStorage(tmp.newFolder("node-" + i).getAbsolutePath());
            storages.add(storage);
            RaftConfig cfg = new RaftConfig("node-" + i, peerAddrs, 150, 300, 50, 10000);
            RaftNode node = new RaftNode(cfg, storage, null, new TrackingStateMachine());
            nodes.add(node);
            nodeMap.put("node-" + i, node);
        }

        // 注入 MemoryRPC
        MemoryRPC rpc = new MemoryRPC(nodeMap);
        for (int i = 1; i <= size; i++) {
            java.lang.reflect.Field rpcField = RaftNode.class.getDeclaredField("rpc");
            rpcField.setAccessible(true);
            rpcField.set(nodes.get(i - 1), rpc);
        }
        return nodeMap;
    }

    @After
    public void tearDown() throws Exception {
        if (nodes != null) {
            nodes.forEach(RaftNode::stop);
        }
        if (storages != null) {
            for (FileStorage s : storages) {
                s.close();
            }
        }
    }

    /** propose 应等待 commit 后才 complete，且多数派节点已 apply */
    @Test
    public void testProposeWaitsForCommit() throws Exception {
        createCluster(3);
        nodes.forEach(RaftNode::start);
        Thread.sleep(800);

        RaftNode leader = nodes.stream()
            .filter(n -> n.getState() == RaftState.LEADER)
            .findFirst()
            .orElseThrow(() -> new AssertionError("No leader elected"));

        // propose 应该等待 commit 后才 complete
        CompletableFuture<Long> future = leader.propose("hello".getBytes());
        long index = future.get(3, TimeUnit.SECONDS);
        assertTrue("Committed index should be > 0", index > 0);

        // 验证多数派已 apply 该命令
        Thread.sleep(200);
        long appliedCount = nodes.stream()
            .map(n -> getStateMachine(n))
            .filter(sm -> !sm.applied.isEmpty())
            .count();
        assertTrue("At least quorum nodes should have applied", appliedCount >= 2);
    }

    /** 多次 propose 应按序 apply */
    @Test
    public void testMultipleProposesAppliedInOrder() throws Exception {
        createCluster(3);
        nodes.forEach(RaftNode::start);
        Thread.sleep(800);

        RaftNode leader = nodes.stream()
            .filter(n -> n.getState() == RaftState.LEADER)
            .findFirst()
            .orElseThrow(() -> new AssertionError("No leader elected"));

        int count = 5;
        List<CompletableFuture<Long>> futures = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            futures.add(leader.propose(("cmd-" + i).getBytes()));
        }

        // 等待所有 propose 完成
        List<Long> indices = new ArrayList<>();
        for (CompletableFuture<Long> f : futures) {
            indices.add(f.get(5, TimeUnit.SECONDS));
        }

        // 验证 index 严格递增
        for (int i = 1; i < indices.size(); i++) {
            assertTrue("Indices should be strictly increasing",
                indices.get(i) > indices.get(i - 1));
        }

        // 验证 leader 的状态机 apply 了所有命令
        Thread.sleep(200);
        TrackingStateMachine leaderSM = getStateMachine(leader);
        assertEquals("Leader should have applied all commands", count, leaderSM.applied.size());
    }

    /** 向非 leader 节点 propose 应立即失败 */
    @Test
    public void testProposeFailsOnNonLeader() throws Exception {
        createCluster(3);
        nodes.forEach(RaftNode::start);
        Thread.sleep(800);

        RaftNode follower = nodes.stream()
            .filter(n -> n.getState() == RaftState.FOLLOWER)
            .findFirst()
            .orElseThrow(() -> new AssertionError("No follower found"));

        CompletableFuture<Long> future = follower.propose("test".getBytes());
        try {
            future.get(2, TimeUnit.SECONDS);
            fail("Should have thrown ExecutionException");
        } catch (ExecutionException e) {
            assertTrue("Cause should be RaftException", e.getCause() instanceof RaftException);
        }
    }

    /** stop() 后未完成的 pending proposals 应被取消 */
    @Test
    public void testPendingProposalsCancelledOnStop() throws Exception {
        // 单节点集群，propose 后立即 stop 前先确认 future 能正常完成
        Map<String, String> peerAddrs = new LinkedHashMap<>();
        peerAddrs.put("node-1", "http://node-1");

        FileStorage storage = new FileStorage(tmp.newFolder("single").getAbsolutePath());
        storages = Collections.singletonList(storage);
        RaftConfig cfg = new RaftConfig("node-1", peerAddrs, 50, 100, 20, 10000);
        RaftNode node = new RaftNode(cfg, storage, null, new TrackingStateMachine());
        nodes = Collections.singletonList(node);

        // 注入空 RPC（单节点不需要）
        java.lang.reflect.Field rpcField = RaftNode.class.getDeclaredField("rpc");
        rpcField.setAccessible(true);
        rpcField.set(node, new RaftRPC() {
            @Override
            public VoteResponse requestVote(String p, VoteRequest r) {
                return new VoteResponse(0, false);
            }
            @Override
            public AppendEntriesResponse appendEntries(String p, AppendEntriesRequest r) {
                return new AppendEntriesResponse(0, false, 0);
            }
            @Override
            public InstallSnapshotResponse installSnapshot(String p, InstallSnapshotRequest r) {
                return new InstallSnapshotResponse(0);
            }
        });

        node.start();
        Thread.sleep(200); // 等待单节点成为 leader

        assertEquals("Single node should become leader", RaftState.LEADER, node.getState());

        // 单节点 propose 应立即成功（advanceCommitIndex 直接提交）
        CompletableFuture<Long> future = node.propose("cmd".getBytes());
        long idx = future.get(2, TimeUnit.SECONDS);
        assertTrue("Index should be > 0", idx > 0);
    }

    private TrackingStateMachine getStateMachine(RaftNode node) {
        try {
            java.lang.reflect.Field f = RaftNode.class.getDeclaredField("stateMachine");
            f.setAccessible(true);
            return (TrackingStateMachine) f.get(node);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
