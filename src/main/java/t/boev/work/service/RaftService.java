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

    private final Object stateLock = new Object();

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
        long nowTerm;
        int candidateId = nodeId();
        TermResponse response = node.startElectionFirstPart();
        if(response.isLeader()){
            return Mono.empty();
        }
        nowTerm = response.term();

        VoteRequest request = new VoteRequest(nowTerm, raftNetworkConfig.getRaftProperties().nodeId());

        log.info(
                "[Node {}] Requesting votes from {} peers for term {}. Need {} votes including self",
                candidateId, raftNetworkConfig.getHosts().size(),
                currentTerm, majority
        );
        return requestVotes(raftNetworkConfig.getHosts(), request).doOnNext(voteResponses -> {
            node.startElectionSecondPart(voteResponses, nowTerm);
        }).then();

    }

    public Mono<Void> heartbeat(){
        int leaderId = nodeId();
        TermResponse term = node.getTerm();

        if(!term.isLeader()){
            return Mono.empty();
        }
        long nowTerm = term.term();

        AppendEntriesRequest request = new AppendEntriesRequest(raftNetworkConfig.getRaftProperties().nodeId(), nowTerm);
        log.debug(
                "[Node {}] Sending heartbeat to {} peers, term={}",
                leaderId, raftNetworkConfig.getHosts().size(), nowTerm
        );
        return appendEntriesRequest(raftNetworkConfig.getHosts(), request).doOnNext(responses -> {
            node.heartbeat(responses, nowTerm);
        }).then();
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
