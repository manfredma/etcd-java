package com.github.etcdjava.raft;

public class RaftException extends RuntimeException {
    public RaftException(String message) { super(message); }
    public RaftException(String message, Throwable cause) { super(message, cause); }
}
