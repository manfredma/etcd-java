package com.github.etcdjava.raft;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.etcdjava.raft.message.*;
import okhttp3.*;

import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * 基于 HTTP + JSON 的 {@link RaftRPC} 实现，使用 OkHttp 作为 HTTP 客户端。
 *
 * <p>每个 Raft RPC 对应一个 HTTP POST 端点：
 * <ul>
 *   <li>RequestVote → {@code POST /raft/vote}</li>
 *   <li>AppendEntries → {@code POST /raft/appendentries}</li>
 *   <li>InstallSnapshot → {@code POST /raft/snapshot}</li>
 * </ul>
 * 请求和响应均使用 Jackson 序列化为 JSON，Content-Type 为 {@code application/json}。
 *
 * <p>超时设置：连接超时和读取超时均为 500ms，远小于选举超时（150~300ms 的典型值）。
 * 这确保网络故障时 RPC 能快速失败，不会长时间阻塞 Raft 事件循环线程。
 * 若目标节点不可达，{@link #post} 方法抛出 {@link RaftException}，
 * 调用方（{@link RaftNode}）在 CompletableFuture 的 catch 块中返回默认的失败响应。
 *
 * <p>对应真实 etcd：真实 etcd 使用 gRPC over HTTP/2 + protobuf，支持流式传输。
 * 本实现使用 HTTP/1.1 + JSON，简化了实现但增加了序列化开销，适合教学目的。
 *
 * <p>线程模型：OkHttp 内部使用线程池处理异步请求，本类的方法是同步阻塞的，
 * 由调用方（{@link RaftNode}）通过 {@code CompletableFuture.supplyAsync()} 异步执行。
 * 本类实例可安全跨线程共享（OkHttp 客户端是线程安全的）。
 */
public class HttpRaftRPC implements RaftRPC {

    /** JSON 媒体类型常量，用于设置 HTTP 请求的 Content-Type */
    private static final MediaType JSON = MediaType.get("application/json; charset=utf-8");

    /** 节点 ID 到 HTTP base URL 的映射，例如 "node-1" → "http://localhost:2379" */
    private final Map<String, String> peers;  // nodeId → base URL
    private final ObjectMapper mapper;
    /**
     * OkHttp 客户端，配置了短超时时间（500ms），确保网络故障时快速失败。
     * OkHttp 客户端内部维护连接池和线程池，应作为单例使用（避免资源浪费）。
     */
    private final OkHttpClient client;

    /**
     * 创建 HttpRaftRPC 实例。
     *
     * @param peers 集群节点 ID 到 HTTP base URL 的映射，不应包含本节点（本节点不需要 HTTP 调用自己）
     */
    public HttpRaftRPC(Map<String, String> peers) {
        this.peers = peers;
        this.mapper = new ObjectMapper();
        this.client = new OkHttpClient.Builder()
            .connectTimeout(500, TimeUnit.MILLISECONDS)  // 连接超时：500ms，快速检测不可达节点
            .readTimeout(500, TimeUnit.MILLISECONDS)     // 读取超时：500ms，避免慢节点阻塞事件循环
            .build();
    }

    /**
     * {@inheritDoc}
     *
     * <p>发送 POST /raft/vote 请求，携带 VoteRequest JSON 体，返回 VoteResponse。
     */
    @Override
    public VoteResponse requestVote(String peerId, VoteRequest request) {
        return post(peerId, "/raft/vote", request, VoteResponse.class);
    }

    /**
     * {@inheritDoc}
     *
     * <p>发送 POST /raft/appendentries 请求，携带 AppendEntriesRequest JSON 体。
     * 心跳和日志复制共用同一端点，通过 entries 字段是否为空区分。
     */
    @Override
    public AppendEntriesResponse appendEntries(String peerId, AppendEntriesRequest request) {
        return post(peerId, "/raft/appendentries", request, AppendEntriesResponse.class);
    }

    /**
     * {@inheritDoc}
     *
     * <p>发送 POST /raft/snapshot 请求，携带完整快照数据（可能较大）。
     * 生产环境应考虑分块传输（chunked transfer），本实现一次性发送。
     */
    @Override
    public InstallSnapshotResponse installSnapshot(String peerId, InstallSnapshotRequest request) {
        return post(peerId, "/raft/snapshot", request, InstallSnapshotResponse.class);
    }

    /**
     * 关闭 OkHttp 客户端，释放线程池和连接池资源。
     *
     * <p>应在节点停止时调用，确保后台线程被正确关闭，避免 JVM 无法退出。
     */
    public void close() {
        client.dispatcher().executorService().shutdown();
        client.connectionPool().evictAll();
    }

    /**
     * 向指定节点发送同步 HTTP POST 请求，并将响应反序列化为指定类型。
     *
     * <p>若目标节点不在 peers 映射中，立即抛出 {@link RaftException}（未知节点）。
     * 若 HTTP 响应状态码非 2xx，抛出包含状态码的 RaftException。
     * 其他网络异常（连接超时、读取超时等）包装为 RaftException 向上传播。
     * 调用方应在 CompletableFuture 的 exceptionally 块中处理这些异常，
     * 返回默认的失败响应（term=0, success=false）。
     *
     * @param peerId       目标节点 ID
     * @param path         HTTP 路径，例如 "/raft/vote"
     * @param body         请求体对象，将被 Jackson 序列化为 JSON
     * @param responseType 响应体的 Java 类型，用于 Jackson 反序列化
     * @param <T>          响应类型参数
     * @return 反序列化后的响应对象
     * @throws RaftException 未知节点、HTTP 错误或网络异常时抛出
     */
    private <T> T post(String peerId, String path, Object body, Class<T> responseType) {
        String baseUrl = peers.get(peerId);
        if (baseUrl == null) {
            throw new RaftException("Unknown peer: " + peerId);
        }
        try {
            byte[] bodyBytes = mapper.writeValueAsBytes(body);
            Request request = new Request.Builder()
                .url(baseUrl + path)
                .post(RequestBody.create(JSON, bodyBytes))
                .build();
            try (Response response = client.newCall(request).execute()) {
                if (!response.isSuccessful()) {
                    throw new RaftException("RPC failed to " + peerId + ": HTTP " + response.code());
                }
                return mapper.readValue(response.body().bytes(), responseType);
            }
        } catch (RaftException e) {
            throw e;  // 直接重新抛出，不再包装
        } catch (Exception e) {
            // 网络异常（连接超时、读取超时、DNS 解析失败等）包装为 RaftException
            throw new RaftException("RPC error to " + peerId + ": " + e.getMessage(), e);
        }
    }
}
