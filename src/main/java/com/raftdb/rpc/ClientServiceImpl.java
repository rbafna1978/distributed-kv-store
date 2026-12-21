package com.raftdb.rpc;

import com.raftdb.proto.ClientServiceGrpc;
import com.raftdb.proto.Command;
import com.raftdb.proto.CommandResponse;
import com.raftdb.raft.RaftNode;
import io.grpc.stub.StreamObserver;

/** Client API. Every operation runs on the leader; other nodes answer "Not Leader" with a leader hint. */
public class ClientServiceImpl extends ClientServiceGrpc.ClientServiceImplBase {
    private final RaftNode raftNode;

    public ClientServiceImpl(RaftNode raftNode) {
        this.raftNode = raftNode;
    }

    @Override
    public void executeCommand(Command request, StreamObserver<CommandResponse> out) {
        if (request.getOperation() == Command.Operation.GET) {
            raftNode.read(request.getKey()).whenComplete((value, ex) ->
                    reply(out, ex, CommandResponse.newBuilder().setSuccess(true).setFound(value != null).setValue(value == null ? "" : value)));
        } else if (request.getOperation() == Command.Operation.SET || request.getOperation() == Command.Operation.DELETE) {
            raftNode.propose(request).whenComplete((ok, ex) -> reply(out, ex, CommandResponse.newBuilder().setSuccess(true)));
        } else {
            reply(out, new IllegalArgumentException("unsupported operation " + request.getOperation()), null);
        }
    }

    private void reply(StreamObserver<CommandResponse> out, Throwable ex, CommandResponse.Builder ok) {
        if (ex == null) {
            out.onNext(ok.build());
        } else {
            String leader = raftNode.getLeaderId();
            out.onNext(CommandResponse.newBuilder().setSuccess(false).setError(describe(ex))
                    .setLeaderId(leader == null ? "" : leader).build());
        }
        out.onCompleted();
    }

    /** "Not Leader..." means retry elsewhere; "TimeoutException" means the outcome of a write is unknown. */
    public static String describe(Throwable ex) {
        while (ex instanceof java.util.concurrent.CompletionException && ex.getCause() != null) ex = ex.getCause();
        return ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
    }
}
