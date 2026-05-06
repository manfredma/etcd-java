package com.github.etcdjava.raft;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.etcdjava.raft.message.*;
import okhttp3.*;

import java.util.Map;
import java.util.concurrent.TimeUnit;

public class HttpRaftRPC implements RaftRPC {

    private static final MediaType JSON = MediaType.get("application/json; charset=utf-8");

    private final Map<String, String> peers;  // nodeId → base URL
    private final ObjectMapper mapper;
    private final OkHttpClient client;

    public HttpRaftRPC(Map<String, String> peers) {
        this.peers = peers;
        this.mapper = new ObjectMapper();
        this.client = new OkHttpClient.Builder()
            .connectTimeout(500, TimeUnit.MILLISECONDS)
            .readTimeout(500, TimeUnit.MILLISECONDS)
            .build();
    }

    @Override
    public VoteResponse requestVote(String peerId, VoteRequest request) {
        return post(peerId, "/raft/vote", request, VoteResponse.class);
    }

    @Override
    public AppendEntriesResponse appendEntries(String peerId, AppendEntriesRequest request) {
        return post(peerId, "/raft/appendentries", request, AppendEntriesResponse.class);
    }

    @Override
    public InstallSnapshotResponse installSnapshot(String peerId, InstallSnapshotRequest request) {
        return post(peerId, "/raft/snapshot", request, InstallSnapshotResponse.class);
    }

    public void close() {
        client.dispatcher().executorService().shutdown();
        client.connectionPool().evictAll();
    }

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
            throw e;
        } catch (Exception e) {
            throw new RaftException("RPC error to " + peerId + ": " + e.getMessage(), e);
        }
    }
}
