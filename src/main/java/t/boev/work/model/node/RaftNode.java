package t.boev.work.model.node;

import jakarta.annotation.PostConstruct;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.w3c.dom.Node;
import reactor.core.publisher.Mono;
import t.boev.work.config.RaftNetworkConfig;
import t.boev.work.model.dto.AppendEntriesRequest;
import t.boev.work.model.dto.AppendEntriesResponse;
import t.boev.work.model.dto.VoteRequest;
import t.boev.work.model.dto.VoteResponse;
import t.boev.work.service.TimeService;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReentrantReadWriteLock;


@Component
@RequiredArgsConstructor
@Slf4j
public class RaftNode {
    private long currentTerm = 0;
    private long commitIndex = 0;
    private long lastApplied = 0;

    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private List<Command> commands = new ArrayList<>();

    private NodeState state = NodeState.FOLLOWER;
    private Integer votedFor = null;
    private int majority;
    private int nodeId;

    private final RaftNetworkConfig raftNetworkConfig;
    private final TimeService timeService;


    @PostConstruct
    public void initMajority(){
        int clusterSize = raftNetworkConfig.getHosts().size() + 1;
        majority = clusterSize / 2 + 1;
        nodeId = raftNetworkConfig.getSelf().id();
    }

    public List<Command> getCommands(){
        lock.readLock().lock();
        try{
            return List.copyOf(commands);
        }finally {
            lock.readLock().unlock();
        }
    }

    public boolean isLeader(){
        lock.readLock().lock();
        try{
            return (state == NodeState.LEADER);
        }finally {
            lock.readLock().unlock();
        }
    }

    public TermResponse getTerm(){
        lock.writeLock().lock();
        try{
            return new TermResponse(state == NodeState.LEADER, currentTerm);
        }finally {
            lock.writeLock().unlock();
        }
    }


    public void heartbeat(List<AppendEntriesResponse> appendEntriesResponses, long nowTerm){
        boolean becameFolder = false;
        long maxTerm = appendEntriesResponses.stream().mapToLong(AppendEntriesResponse::getTerm).max().orElse(currentTerm);
        lock.writeLock().lock();
        try{
            if (state != NodeState.LEADER || currentTerm != nowTerm){
                becameFolder = true;
                log.debug(
                        "[Node {}] Ignoring stale heartbeat results. State={}, currentTerm={}, heartbeatTerm={}",
                        nodeId, state, currentTerm, nowTerm
                );

            }
            else{
                if(maxTerm > currentTerm){
                    log.warn(
                            "[Node {}] Higher term {} received in heartbeat response (current term {}). Stepping down",
                            nodeId, maxTerm, currentTerm
                    );
                    currentTerm = maxTerm;
                    votedFor = null;
                    state = NodeState.FOLLOWER;
                    becameFolder = true;

                }
            }
        }finally {
            lock.writeLock().unlock();
        }

        if(becameFolder){
            timeService.stopHeartbeatTimer();
            timeService.resetElectionTimer();
        }
        lock.readLock().lock();
        try{
            if (state == NodeState.LEADER) {
                timeService.resetHeartbeatTimer();
            }
        }finally {
            lock.readLock().unlock();
        }
    }
    public TermResponse startElectionFirstPart(){
        timeService.stopElectionTimer();
        log.debug("Начал выбор лидера");
        System.out.println("НАчал выбор лидера!!!");
        lock.writeLock().lock();
        try{
            if (state == NodeState.LEADER){
                log.debug(
                        "[Node {}] Election callback ignored: already LEADER in term {}",
                        nodeId, currentTerm
                );
                return new TermResponse(true, currentTerm);
            }
            currentTerm++;
            state = NodeState.CANDIDATE;
            votedFor = nodeId;
            return new TermResponse(false, currentTerm);

        }finally {
            lock.writeLock().unlock();
        }
    }

    public void startElectionSecondPart(List<VoteResponse> voteResponses, long nowTerm){
        boolean becameFollower = false;
        boolean retryElection = false;
        boolean becameLeader = false;

        long maxTerm = voteResponses.stream().mapToLong(VoteResponse::getTerm).max().orElse(currentTerm);
        lock.writeLock().lock();
        try{
            if(maxTerm > currentTerm){
                log.warn(
                        "[Node {}] Received higher term {} while election term is {}. Stepping down",
                        nodeId, maxTerm, currentTerm
                );
                currentTerm = maxTerm;
                votedFor = null;
                state = NodeState.FOLLOWER;
                becameFollower = true;

            } else if(state == NodeState.CANDIDATE && currentTerm == nowTerm) {
                long receivedVotes = voteResponses.stream()
                        .filter(r -> r.getTerm() == nowTerm)
                        .filter(VoteResponse::isVoteGranted)
                        .count();

                long totalVotes = receivedVotes + 1;
                log.info(
                        "[Node {}] Election results for term {}: votes={}/{}, majority={}",
                        nodeId, nowTerm, totalVotes,
                        raftNetworkConfig.getHosts().size() + 1, majority
                );

                if (totalVotes >= majority) {
                    state = NodeState.LEADER;
                    becameLeader = true;
                    log.info(
                            "[Node {}] *** BECAME LEADER *** term={}, votes={}",
                            nodeId, currentTerm, totalVotes
                    );

                }
                else {
                    retryElection = true;
                    state = NodeState.FOLLOWER;
                    log.warn(
                            "[Node {}] Election failed in term {}. Received {} votes, need {}. Returning to FOLLOWER",
                            nodeId, nowTerm, totalVotes, majority
                    );
                }
            }
        }finally{
            lock.writeLock().unlock();
        }
        if (becameLeader) {
            log.info("[Node {}] Stopping election timer", nodeId);
            timeService.stopElectionTimer();

            log.info("[Node {}] Starting leader heartbeat timer", nodeId);
            timeService.resetHeartbeatTimer();

        } else if (becameFollower) {
            log.info("[Node {}] Resetting election timer after higher term", nodeId);

            timeService.resetElectionTimer();

        } else if (retryElection) {
            log.info("[Node {}] Resetting election timer after failed election", nodeId);
            timeService.resetElectionTimer();
        }



    }

    public VoteResponse vote(VoteRequest request){
        lock.writeLock().lock();
        boolean granted;
        boolean resetTimer = false;
        boolean stopHeartbeat = false;
        try{
            log.debug(
                    "Получен RequestVote: candidateId={}, requestTerm={}, currentTerm={}, votedFor={}",
                    request.getCandidateId(), request.getTerm(), currentTerm, votedFor
            );
            if (request.getTerm() < currentTerm) {
                log.debug(
                        "Голос отклонён: устаревший терм. candidateId={}, requestTerm={}, currentTerm={}",
                        request.getCandidateId(), request.getTerm(), currentTerm
                );
                return new VoteResponse(false, currentTerm);
            }
            if (request.getTerm() > currentTerm) {
                log.info(
                        "Обнаружен более высокий терм: {} -> {}. Переход в FOLLOWER",
                        currentTerm, request.getTerm()
                );
                currentTerm = request.getTerm();
                votedFor = null;
                state = NodeState.FOLLOWER;
                resetTimer = true;

            }
            if (votedFor == null || votedFor.equals(request.getCandidateId())) {
                votedFor = request.getCandidateId();
                granted = true;
                resetTimer = true;
                stopHeartbeat = true;
                timeService.resetElectionTimer();
                log.info(
                        "Голос выдан: candidateId={}, term={}",
                        request.getCandidateId(), currentTerm
                );
            } else {
                log.info(
                        "В голосе отказано: candidateId={}, term={}, уже проголосовали за candidateId={}",
                        request.getCandidateId(), currentTerm, votedFor
                );
                granted = false;
            }

        }finally {
            lock.writeLock().unlock();
        }
        if (stopHeartbeat) {
            timeService.stopHeartbeatTimer();
        }
        if (resetTimer) {
            timeService.resetElectionTimer();
        }
        return new VoteResponse(granted, currentTerm);

    }

    public AppendEntriesResponse append(AppendEntriesRequest request){
        lock.writeLock().lock();
        long responseTerm;
        try{
            log.debug(
                    "Получен AppendEntries: requestTerm={}, currentTerm={}, state={}",
                    request.getTerm(), currentTerm, state
            );
            if(request.getTerm() < currentTerm){
                log.debug(
                        "AppendEntries отклонён: устаревший терм. requestTerm={}, currentTerm={}",
                        request.getTerm(), currentTerm
                );
                return new AppendEntriesResponse(currentTerm, false);
            }

            if(request.getTerm() > currentTerm){
                log.info(
                        "Обнаружен более высокий терм при получении Entries: {} -> {}. Переход в FOLLOWER",
                        currentTerm, request.getTerm()
                );
                currentTerm = request.getTerm();
                votedFor = null;
            }
            if (state != NodeState.FOLLOWER) {
                log.info("Переход в FOLLOWER после получения AppendEntries");
            }
            state = NodeState.FOLLOWER;
            responseTerm = currentTerm;
            timeService.stopHeartbeatTimer();
            timeService.resetElectionTimer();

//                heartbeatTimer.stop();
//                electionTimer.reset();
            log.debug(
                    "AppendEntries принят: term={}, election timer сброшен",
                    responseTerm
            );

        }finally {
            lock.writeLock().unlock();
        }


        return new AppendEntriesResponse(responseTerm, true);
    }





}
