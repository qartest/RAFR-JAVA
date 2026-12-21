package t.boev.work.service;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import t.boev.work.config.RaftNetworkConfig;
import t.boev.work.model.dto.AppendEntriesRequest;
import t.boev.work.model.dto.AppendEntriesResponse;
import t.boev.work.model.dto.VoteRequest;
import t.boev.work.model.dto.VoteResponse;
import t.boev.work.model.node.*;
import t.boev.work.transport.RaftNodeClient;

import java.net.URI;
import java.time.Duration;
import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class RaftService {

    private final RaftNetworkConfig raftNetworkConfig;
    private final RaftNodeClient raftNodeClient;
    private final TimeService timeService;
    private final RaftNode node;

    private long currentTerm = 0;
    private NodeState state = NodeState.FOLLOWER;
    private Integer votedFor = null;
    private int majority;

    private static final Duration RPC_TIMEOUT = Duration.ofSeconds(1);

    private int nodeId() {
        return raftNetworkConfig.getRaftProperties().nodeId();
    }

    @PostConstruct
    public void initElectionTimer() {
        int clusterSize = raftNetworkConfig.getHosts().size() + 1;
        majority = clusterSize / 2 + 1;
        timeService.setElectionCallback(() -> startElection()
                .doOnError(error ->
                        log.error("[Node {}] Election callback failed",
                                nodeId(), error)
                )
                .subscribe());
        timeService.setHeartbeatCallback(() -> heartbeat().doOnError(error ->
                        log.error("[Node {}] Heartbeat  failed",
                                nodeId(), error)
                )
                .subscribe());
        log.info(
                "[Node {}] Raft started. State={}, term={}, clusterSize={}, majority={}, peers={}",
                nodeId(), state, currentTerm, clusterSize, majority,
                raftNetworkConfig.getHosts()
        );

        log.info("[Node {}] Starting election timer", nodeId());
        timeService.resetElectionTimer();
    }

    public Mono<Void> startElection(){
        return Mono.defer(() -> {
            var election = node.startElection();
            if (election.isEmpty()) return Mono.empty();
            var request = election.get();

            log.info(
                    "[Node {}] Requesting votes from {} peers for term {}. Need {} votes including self",
                    nodeId(), raftNetworkConfig.getHosts().size(),
                    currentTerm, majority
            );

            return Flux.fromIterable(raftNetworkConfig.getHosts2().entrySet())
                    .flatMap(peer -> Mono.defer(() ->
                                    raftNodeClient.requestVote(peer.getValue(), request))
                            .timeout(RPC_TIMEOUT)
                            .doOnNext(response -> node.onVoteResponse(peer.getKey(), request, response))
                            .onErrorResume(error -> {
                                log.debug("RequestVote to {} failed: {}", peer.getKey(), error.toString());
                                return Mono.empty();
                            }))
                    .then();
        });

    }

    public Mono<Void> heartbeat(){
        return Mono.defer(() -> Flux.fromIterable(node.createRequests())
                .flatMap(sent -> Mono.defer(() ->
                                raftNodeClient.appendEntries(sent.uri(), sent.request()))
                        .timeout(RPC_TIMEOUT)
                        .doOnNext(response -> node.onAppendResponse(sent, response))
                        .onErrorResume(error -> {
                            log.debug("AppendEntries to {} failed: {}", sent.peerId(), error.toString());
                            return Mono.empty();
                        })
                        .doFinally(signal -> node.finishReplication(sent)))
                .then());

    }


    public Mono<AppendEntriesResponse> onAppendEntries(AppendEntriesRequest request){
        return Mono.fromSupplier(() -> {
            return node.append(request);
        });
    }

    public Mono<VoteResponse> onVote(VoteRequest request){
        return Mono.fromSupplier(() -> {
             return node.vote(request);
        });

    }

    private Mono<List<VoteResponse>> requestVotes(List<URI> URI, VoteRequest request){
        return Flux.fromIterable(URI).flatMap(uri -> raftNodeClient.requestVote(uri, request)).collectList();

    }

    private Mono<List<AppendEntriesResponse>> appendEntriesRequest(List<URI> URI, AppendEntriesRequest request){
        return Flux.fromIterable(URI).flatMap(uri -> raftNodeClient.appendEntries(uri, request)).collectList();
    }

}
