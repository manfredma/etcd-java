package com.github.etcdjava.server.controller;

import com.github.etcdjava.kvstore.*;
import com.github.etcdjava.server.dto.ApiResponse;
import com.github.etcdjava.server.dto.ResponseHeader;
import com.github.etcdjava.raft.RaftNode;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.context.request.async.DeferredResult;

import java.util.*;
import java.util.function.Consumer;

@RestController
@RequestMapping("/v3/watch")
public class WatchController {

    @Autowired private KVStore kvStore;
    @Autowired private RaftNode raftNode;

    private static final long WATCH_TIMEOUT_MS = 30_000;

    @GetMapping
    public DeferredResult<ApiResponse> watch(
            @RequestParam String key,
            @RequestParam(defaultValue = "0") long revision,
            @RequestParam(defaultValue = "false") boolean prefix) {

        DeferredResult<ApiResponse> result = new DeferredResult<>(WATCH_TIMEOUT_MS);

        Consumer<List<WatchEvent>> callback = events -> {
            ApiResponse resp = new ApiResponse();
            resp.setHeader(new ResponseHeader("etcd-java-cluster", raftNode.getNodeId(),
                kvStore.getCurrentRevision(), raftNode.getCurrentTerm()));
            resp.setEvents(events);
            result.setResult(resp);
        };

        final String watchId;
        if (prefix) {
            watchId = kvStore.getWatchManager().watchPrefix(key, revision, callback);
        } else {
            watchId = kvStore.getWatchManager().watch(key, revision, callback);
        }

        // 超时时返回空事件列表
        result.onTimeout(() -> {
            kvStore.getWatchManager().unwatch(watchId);
            ApiResponse resp = new ApiResponse();
            resp.setHeader(new ResponseHeader("etcd-java-cluster", raftNode.getNodeId(),
                kvStore.getCurrentRevision(), raftNode.getCurrentTerm()));
            resp.setEvents(Collections.emptyList());
            result.setResult(resp);
        });

        return result;
    }
}
