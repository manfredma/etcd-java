package com.github.etcdjava.server.config;

import com.github.etcdjava.kvstore.KVStore;
import com.github.etcdjava.raft.*;
import com.github.etcdjava.storage.FileStorage;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.IOException;

@Configuration
public class EtcdConfig {

    @Bean(destroyMethod = "stop")
    public KVStore kvStore() {
        return new KVStore();
    }

    @Bean(destroyMethod = "close")
    public FileStorage fileStorage(EtcdProperties props) throws IOException {
        return new FileStorage(props.getDataDir() + "/" + props.getNodeId());
    }

    @Bean(destroyMethod = "close")
    public HttpRaftRPC raftRPC(EtcdProperties props) {
        return new HttpRaftRPC(props.parsePeers());
    }

    @Bean
    public RaftConfig raftConfig(EtcdProperties props) {
        return new RaftConfig(
            props.getNodeId(),
            props.parsePeers(),
            props.getElectionTimeoutMin(),
            props.getElectionTimeoutMax(),
            props.getHeartbeatInterval(),
            props.getSnapshotThreshold()
        );
    }

    @Bean(initMethod = "start", destroyMethod = "stop")
    public RaftNode raftNode(RaftConfig config, FileStorage storage,
                             HttpRaftRPC rpc, KVStore kvStore) {
        return new RaftNode(config, storage, rpc, kvStore);
    }
}
