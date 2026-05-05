package com.github.etcdjava.raft;

import com.github.etcdjava.raft.message.*;
import com.github.etcdjava.storage.*;
import org.junit.*;
import org.junit.rules.TemporaryFolder;

import java.util.*;
import java.util.concurrent.*;

import static org.junit.Assert.*;

public class RaftElectionTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    private List<RaftNode> nodes;
    private List<FileStorage> storages;

    /** 内存网络 RPC：直接调用目标节点的 handle 方法 */
    static class MemoryRPC implements RaftRPC {
        private final Map<String, RaftNode> nodeMap;
        MemoryRPC(Map<String, RaftNode> nodeMap) { this.nodeMap = nodeMap; }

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

    /** 空状态机实现，用于测试 */
    static class NoopStateMachine implements StateMachine {
        @Override
        public void apply(LogEntry entry) {}
        @Override
        public byte[] takeSnapshot() { return new byte[0]; }
        @Override
        public void applySnapshot(byte[] snapshotData) {}
    }

    private Map<String, RaftNode> createCluster(int size) throws Exception {
        Map<String, String> peerAddrs = new HashMap<>();
        for (int i = 1; i <= size; i++) peerAddrs.put("node-" + i, "http://node-" + i);

        storages = new ArrayList<>();
        nodes = new ArrayList<>();
        Map<String, RaftNode> nodeMap = new LinkedHashMap<>();

        for (int i = 1; i <= size; i++) {
            FileStorage storage = new FileStorage(
                tmp.newFolder("node-" + i).getAbsolutePath());
            storages.add(storage);
            RaftConfig cfg = new RaftConfig("node-" + i, peerAddrs, 150, 300, 50, 10000);
            // 先用 null RPC 占位，后面替换
            RaftNode node = new RaftNode(cfg, storage, null, new NoopStateMachine());
            nodes.add(node);
            nodeMap.put("node-" + i, node);
        }

        // 创建真实的 MemoryRPC 并注入
        for (int i = 1; i <= size; i++) {
            RaftNode node = nodes.get(i - 1);
            // 通过反射注入 rpc 字段
            java.lang.reflect.Field rpcField = RaftNode.class.getDeclaredField("rpc");
            rpcField.setAccessible(true);
            rpcField.set(node, new MemoryRPC(nodeMap));
        }
        return nodeMap;
    }

    @After
    public void tearDown() throws Exception {
        if (nodes != null) nodes.forEach(RaftNode::stop);
        if (storages != null) { for (FileStorage s : storages) s.close(); }
    }

    @Test
    public void testLeaderElectedInSingleTermCluster() throws Exception {
        createCluster(3);
        nodes.forEach(RaftNode::start);

        // 等待选举完成（最多 1 秒）
        Thread.sleep(1000);

        long leaderCount = nodes.stream()
            .filter(n -> n.getState() == RaftState.LEADER).count();
        assertEquals("Should have exactly one leader", 1, leaderCount);

        long followerCount = nodes.stream()
            .filter(n -> n.getState() == RaftState.FOLLOWER).count();
        assertEquals("Should have two followers", 2, followerCount);
    }

    @Test
    public void testAllNodesAgreeOnSameTerm() throws Exception {
        createCluster(3);
        nodes.forEach(RaftNode::start);
        Thread.sleep(1000);

        long term = nodes.get(0).getCurrentTerm();
        assertTrue("Term should be positive", term > 0);
        for (RaftNode node : nodes) {
            assertEquals("All nodes should have same term", term, node.getCurrentTerm());
        }
    }
}
