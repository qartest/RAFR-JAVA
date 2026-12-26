package t.boev.work.model.node;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import t.boev.work.config.RaftNetworkConfig;
import t.boev.work.model.NotLeaderException;
import t.boev.work.model.dto.*;
import t.boev.work.service.TimeService;

import java.net.URI;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantReadWriteLock;


@Component
@RequiredArgsConstructor
@Slf4j
public class RaftNode {
    private long currentTerm = 0;

    private long commitIndex = 0; // Индекс последней записи, которая считается надежно зафиксированной в Raft
    private long lastApplied = 0; // Индекс последней примененной записи к нашей State Machine. Нужна для учитывания задержки применения команд.

    private final Map<Integer, Long> nextIndex = new HashMap<>(); // Следующий индекс для отправки
    private final Map<Integer, Long> matchIndex = new HashMap<>(); // Последний подтвержденный индекс конкретного Follower

    private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
    private List<LogEntry> logs = new ArrayList<>();
    private final Set<Integer> votes = new HashSet<>();

    private NodeState state = NodeState.FOLLOWER;
    private Integer votedFor = null;
    private Integer leaderId;
    private int majority;
    private int nodeId;

    private final NavigableMap<Long, PendingCommit> pendingCommits =
            new TreeMap<>();

   private final Map<Integer, Replication> inFlight = new HashMap<>(); // нужно, чтобы не было нескольких отправок, одному узлу, так как мы обновляем таймер еще до получения всех ответов, то мы можем несколько раз отправить heartbeat не получив ответа, а потом получить несколько ответов.

    private final RaftNetworkConfig raftNetworkConfig;
    private final TimeService timeService;


    @PostConstruct
    public void initMajority(){
        int clusterSize = raftNetworkConfig.getHosts().size() + 1;
        majority = clusterSize / 2 + 1;
        nodeId = raftNetworkConfig.getSelf().id();
    }

    private long lastLogIndex() { return logs.size(); }
    private long termAt(long index) {
        return index == 0 ? 0 : logs.get(Math.toIntExact(index - 1)).getTerm();
    }

    public List<LogEntry> getCommands(){
        lock.readLock().lock();
        try{
            return List.copyOf(logs);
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

    private void becomeFollower(long term, Integer knownLeader) {

        if (state != NodeState.FOLLOWER || term != currentTerm
                || !Objects.equals(leaderId, knownLeader)) {
            log.info("[Node {}] {} -> FOLLOWER: term={} -> {}, leaderId={}",
                    nodeId, state, currentTerm, term, knownLeader);
        }
        if (term > currentTerm) {
            currentTerm = term;
            votedFor = null;
        }
        state = NodeState.FOLLOWER;
        leaderId = knownLeader;
        votes.clear();
        nextIndex.clear();
        matchIndex.clear();
        inFlight.clear();
        timeService.stopHeartbeatTimer();

    }

    private void becomeLeader() {
        state = NodeState.LEADER;
        leaderId = nodeId;
        nextIndex.clear();
        matchIndex.clear();
        inFlight.clear();
        for (int peerId : raftNetworkConfig.getHosts2().keySet()) {
            nextIndex.put(peerId, lastLogIndex() + 1);
            matchIndex.put(peerId, 0L);
        }
        timeService.stopElectionTimer();
        timeService.resetHeartbeatTimer();
        log.info("[Node {}] *** BECAME LEADER *** term={}, votes={}/{}, lastLogIndex={}, nextIndex={}",
                nodeId, currentTerm, votes.size(), majority, lastLogIndex(), nextIndex);
    }


    public List<Replication> createRequests() {
        lock.writeLock().lock();
        try {
            if (state != NodeState.LEADER) return List.of();

            // Тут обновляем таймер, это быстро...
            timeService.resetHeartbeatTimer();

            List<Replication> result = new ArrayList<>();
            for (var peer : raftNetworkConfig.getHosts2().entrySet()) {
                int id = peer.getKey();
                if (inFlight.containsKey(id)) continue; // Вот блокировка, чтобы несколько раз не срать вызовами

                long next = nextIndex.get(id);
                long prev = next - 1;
                List<LogEntry> entries = List.copyOf(
                        logs.subList(Math.toIntExact(next - 1), logs.size()));
                var request = new AppendEntriesRequest(nodeId, currentTerm,
                        prev, termAt(prev), entries, commitIndex);
                var replication = new Replication(id, peer.getValue(), request);
                inFlight.put(id, replication);
                result.add(replication);
            }
            return result;
        } finally { lock.writeLock().unlock(); }
    }

    public void onAppendResponse(Replication sent, AppendEntriesResponse response) {
        lock.writeLock().lock();
        try {
            if (response.getNodeId() != sent.peerId()) return;
            if (response.getCurrentTerm() > currentTerm) {
                becomeFollower(response.getCurrentTerm(), null);
                timeService.resetElectionTimer();
                return;
            }
            if (state != NodeState.LEADER || sent.request().getTerm() != currentTerm
                    || response.getCurrentTerm() != currentTerm
                    || inFlight.get(sent.peerId()) != sent) return;

            int id = sent.peerId();
            if (response.isSuccess()) {
                long confirmed = sent.request().getPrevLogIndex() + sent.request().getLogs().size();
                matchIndex.put(id, Math.max(matchIndex.get(id), confirmed));
                nextIndex.put(id, matchIndex.get(id) + 1);
                advanceCommitIndex();
            } else {
                // Сбрасываем matchIndex eуеньшаем на 1 и после уже пробуем еще раз.
                matchIndex.put(id, 0L);

                long conflictIndex = response.getConflictIndex();

                if (conflictIndex > 0) {

                    nextIndex.put(id, Math.max(
                            1L,
                            Math.min(conflictIndex, nextIndex.get(id) - 1)
                    ));

                } else {

                    nextIndex.put(id, Math.max(1L, nextIndex.get(id) - 1));
                }
            }
        } finally { lock.writeLock().unlock(); }
    }
    //производим фиксацию нашей записи. Смотрим какие записи есть и все тут.
    private void  advanceCommitIndex() {
        for (long n = lastLogIndex(); n > commitIndex; n--) {
            if (termAt(n) != currentTerm) continue;
            long confirmed = 1; // лидер уже имеет это запись
            for (long matched : matchIndex.values()) // смотрим кто принял эту запись
                if (matched >= n) confirmed++;
            if (confirmed >= majority) {
                commitIndex = n;
                return;
            }
        }

    }

    public void finishReplication(Replication sent) {
        lock.writeLock().lock();
        try {
            if (inFlight.get(sent.peerId()) == sent) inFlight.remove(sent.peerId());
        } finally { lock.writeLock().unlock(); }
    }

    public Optional<VoteRequest> startElection() {
        lock.writeLock().lock();
        try {
            if (state == NodeState.LEADER) return Optional.empty();
            currentTerm++;
            state = NodeState.CANDIDATE;
            leaderId = null;
            votedFor = nodeId;
            votes.clear();
            votes.add(nodeId);
            log.info("[Node {}] Starting election: term={}, votes={}/{}, lastLogIndex={}, lastLogTerm={}",
                    nodeId, currentTerm, votes.size(), majority, lastLogIndex(), termAt(lastLogIndex()));
            // Do not wait for all peers before arming the next election timeout.
            timeService.resetElectionTimer();
            if (votes.size() >= majority) {
                becomeLeader();
                return Optional.empty();
            }
            return Optional.of(new VoteRequest(currentTerm, nodeId,
                    lastLogIndex(), termAt(lastLogIndex())));
        } finally { lock.writeLock().unlock(); }
    }


    public void onVoteResponse(int peerId, VoteRequest request, VoteResponse response) {
        lock.writeLock().lock();
        try {
            if (response.getTerm() > currentTerm) {
                becomeFollower(response.getTerm(), null);
                timeService.resetElectionTimer();
                return;
            }
            if (state != NodeState.CANDIDATE || currentTerm != request.getTerm()
                    || response.getTerm() != currentTerm) {
                log.debug("[Node {}] Ignoring stale RequestVote response from {}: requestTerm={}, responseTerm={}, currentTerm={}, state={}",
                        nodeId, peerId, request.getTerm(), response.getTerm(), currentTerm, state);
                return;
            }
            log.debug("[Node {}] RequestVote response from {}: term={}, granted={}",
                    nodeId, peerId, response.getTerm(), response.isVoteGranted());
            if (response.isVoteGranted() && raftNetworkConfig.getHosts2().containsKey(peerId)) {
                votes.add(peerId);
                log.info("[Node {}] Vote from {}: term={}, votes={}/{}",
                        nodeId, peerId, currentTerm, votes.size(), majority);
                if (votes.size() >= majority) becomeLeader();
            }
        } finally { lock.writeLock().unlock(); }
    }

    public ShowLogResponse showLog() {
        lock.readLock().lock();
        try {
            List<ShowLogResponse.IndexedEntry> entries = new ArrayList<>();
            for (int i = 0; i < logs.size(); i++) {
                long index = (long) i + 1;
                LogEntry entry = logs.get(i);
                entries.add(new ShowLogResponse.IndexedEntry(index, entry.getTerm(),
                        entry.getCommand(), index <= commitIndex));
            }
            return new ShowLogResponse(nodeId, leaderId, state, currentTerm,
                    commitIndex, lastApplied, List.copyOf(entries));
        } finally { lock.readLock().unlock(); }
    }

    public AddEntryResponse addEntry(String command) {
        if (command == null || command.isBlank()) {
            throw new IllegalArgumentException("command must not be blank");
        }

        final long index;
        final long term;

        lock.writeLock().lock();

        try {
            if (state != NodeState.LEADER) {
                throw new NotLeaderException(leaderId);
            }

            term = currentTerm;

            logs.add(new LogEntry(command, term));

            index = lastLogIndex();

            // Для кластера из одной ноды.
            if (majority == 1) {
                advanceCommitIndex();
                return new AddEntryResponse(index, term, commitIndex >= index);
            }

        } finally {
            lock.writeLock().unlock();
        }

        for (int attempt = 0; attempt < 100; attempt++) {

            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return new AddEntryResponse(index, term, false);
            }

            lock.readLock().lock();

            try {
                if (state != NodeState.LEADER || currentTerm != term) {
                    return new AddEntryResponse(index, term, false);
                }

                if (commitIndex >= index) {
                    return new AddEntryResponse(index, term, true);
                }

            } finally {
                lock.readLock().unlock();
            }
        }

        return new AddEntryResponse(index, term, false);
    }





    public VoteResponse vote(VoteRequest request){
        lock.writeLock().lock();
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
                becomeFollower(request.getTerm(), null);
                timeService.resetElectionTimer();

            }
            long myLastTerm = termAt(lastLogIndex());
            boolean upToDate = request.getLastLogTerm() > myLastTerm
                    || (request.getLastLogTerm() == myLastTerm && request.getLastLogIndex() >= lastLogIndex());

            boolean granted = upToDate && (votedFor == null || votedFor == request.getCandidateId());
            if (granted) {
                votedFor = request.getCandidateId();
                timeService.resetElectionTimer();
            }
            log.debug("[Node {}] RequestVote: candidate={}, term={}, granted={}, upToDate={}, votedFor={}, candidateLastIndex={}, candidateLastTerm={}, localLastIndex={}, localLastTerm={}",
                    nodeId, request.getCandidateId(), currentTerm, granted, upToDate, votedFor,
                    request.getLastLogIndex(), request.getLastLogTerm(), lastLogIndex(), myLastTerm);
            return new VoteResponse(granted, currentTerm);

        }finally {
            lock.writeLock().unlock();
        }
    }
    private AppendEntriesResponse appendResult(boolean success, long conflictIndex) {
        return new AppendEntriesResponse(currentTerm, success, nodeId, conflictIndex);
    }

    public AppendEntriesResponse append(AppendEntriesRequest request) {
        lock.writeLock().lock();
        try {
            log.debug(
                    "Получен append: LeaderId={}, requestTerm={}, getPrevLogTerm={}, getPrevLogIndex={} getLeaderCommit={}, LOGSIZE={}",
                    request.getLeaderId(), request.getTerm(), request.getPrevLogTerm(), request.getPrevLogIndex(), request.getLeaderCommit(), request.getLogs().size()
            );
            if (request.getTerm() < currentTerm) return appendResult(false, -1);

            becomeFollower(request.getTerm(), request.getLeaderId());
            timeService.resetElectionTimer();

            long prev = request.getPrevLogIndex();
            List<LogEntry> incoming = request.getLogs();

            for (LogEntry entry : incoming) {
                if (entry == null || entry.getTerm() < 0 || entry.getTerm() > request.getTerm()
                        || entry.getCommand() == null) return appendResult(false, -1);
            }

            if (prev < 0 || incoming == null || request.getLeaderCommit() < 0 || (prev == 0 && request.getPrevLogTerm() != 0)) {
                return appendResult(false, -1);
            }


            if (prev > lastLogIndex()) {
                return appendResult(false, lastLogIndex() + 1);
            }

            if (termAt(prev) != request.getPrevLogTerm()) {

                long conflictTerm = termAt(prev);
                long conflictIndex = prev;

                while (conflictIndex > 1
                        && termAt(conflictIndex - 1) == conflictTerm) {

                    conflictIndex--;
                }

                return appendResult(false, conflictIndex);
            }

            long index = prev + 1;
            for (LogEntry entry : incoming) {
                if (index <= lastLogIndex()) { // тут смотрим на индекс и от него пляшем
                    if (termAt(index) != entry.getTerm()) { // ищем конфликтные записи
                        if (index <= commitIndex) return appendResultFalse(false); // не удаляем подтвержденые записи
                        logs.subList(Math.toIntExact(index - 1), logs.size()).clear(); // удаляю не нужное
                        logs.add(entry); // добавляю одну запись, и ++ index потом
                    } else if (!logs.get(Math.toIntExact(index - 1)).equals(entry)) {// тут термы совпадают но записи нет

                        return appendResultFalse(false);
                    }
                } else {
                    logs.add(entry);
                }
                index++;
            }

            commitIndex = Math.max(commitIndex,
                    Math.min(request.getLeaderCommit(), prev + incoming.size())); // commitIndex никогда не уменшьшается, и берем минимум из подтвежденного.
            return appendResultGood(true);
        } finally { lock.writeLock().unlock(); }
    }

    private AppendEntriesResponse appendResultGood(boolean success) {
        return appendResult(success, -2);
    }
    private AppendEntriesResponse appendResultFalse(boolean success){
        return appendResult(success, -1);
    }


//    private List<LogEntryResponse> createLogs(Integer nextIndex){
//        List<LogEntryResponse> answerLogs = new ArrayList<>();
//
//        // Размер логов у нас тип всего
//        for(int i = logs.size(); i > nextIndex; --i){
//
//        }
}

//    public void heartbeat(List<AppendEntriesResponse> appendEntriesResponses, long nowTerm){
//        boolean becameFolder = false;
//        long maxTerm = appendEntriesResponses.stream().mapToLong(AppendEntriesResponse::getCurrentTerm).max().orElse(currentTerm);
//        lock.writeLock().lock();
//        try{
//            if (state != NodeState.LEADER || currentTerm != nowTerm){
//                becameFolder = true;
//                log.debug(
//                        "[Node {}] Ignoring stale heartbeat results. State={}, currentTerm={}, heartbeatTerm={}",
//                        nodeId, state, currentTerm, nowTerm
//                );
//
//            }
//            else{
//                if(maxTerm > currentTerm){
//                    log.warn(
//                            "[Node {}] Higher term {} received in heartbeat response (current term {}). Stepping down",
//                            nodeId, maxTerm, currentTerm
//                    );
//                    currentTerm = maxTerm;
//                    votedFor = null;
//                    state = NodeState.FOLLOWER;
//                    becameFolder = true;
//
//                }
//            }
//        }finally {
//            lock.writeLock().unlock();
//        }
//
//        if(becameFolder){
//            timeService.stopHeartbeatTimer();
//            timeService.resetElectionTimer();
//        }
//        lock.readLock().lock();
//        try{
//            if (state == NodeState.LEADER) {
//                timeService.resetHeartbeatTimer();
//            }
//        }finally {
//            lock.readLock().unlock();
//        }
//    }


//    public TermResponse startElectionFirstPart(){
//        timeService.stopElectionTimer();
//        log.debug("Начал выбор лидера");
//        System.out.println("НАчал выбор лидера!!!");
//        lock.writeLock().lock();
//        try{
//            if (state == NodeState.LEADER){
//                log.debug(
//                        "[Node {}] Election callback ignored: already LEADER in term {}",
//                        nodeId, currentTerm
//                );
//                return new TermResponse(true, currentTerm);
//            }
//            currentTerm++;
//            state = NodeState.CANDIDATE;
//            votedFor = nodeId;
//            return new TermResponse(false, currentTerm);
//
//        }finally {
//            lock.writeLock().unlock();
//        }
//    }

//    public void startElectionSecondPart(List<VoteResponse> voteResponses, long nowTerm){
//        boolean becameFollower = false;
//        boolean retryElection = false;
//        boolean becameLeader = false;
//
//        long maxTerm = voteResponses.stream().mapToLong(VoteResponse::getTerm).max().orElse(currentTerm);
//        lock.writeLock().lock();
//        try{
//            if(maxTerm > currentTerm){
//                log.warn(
//                        "[Node {}] Received higher term {} while election term is {}. Stepping down",
//                        nodeId, maxTerm, currentTerm
//                );
//                currentTerm = maxTerm;
//                votedFor = null;
//                state = NodeState.FOLLOWER;
//                becameFollower = true;
//
//            } else if(state == NodeState.CANDIDATE && currentTerm == nowTerm) {
//                long receivedVotes = voteResponses.stream()
//                        .filter(r -> r.getTerm() == nowTerm)
//                        .filter(VoteResponse::isVoteGranted)
//                        .count();
//
//                long totalVotes = receivedVotes + 1;
//                log.info(
//                        "[Node {}] Election results for term {}: votes={}/{}, majority={}",
//                        nodeId, nowTerm, totalVotes,
//                        raftNetworkConfig.getHosts().size() + 1, majority
//                );
//
//                if (totalVotes >= majority) {
//                    state = NodeState.LEADER;
//                    becameLeader = true;
//                    log.info(
//                            "[Node {}] *** BECAME LEADER *** term={}, votes={}",
//                            nodeId, currentTerm, totalVotes
//                    );
//
//                }
//                else {
//                    retryElection = true;
//                    state = NodeState.FOLLOWER;
//                    log.warn(
//                            "[Node {}] Election failed in term {}. Received {} votes, need {}. Returning to FOLLOWER",
//                            nodeId, nowTerm, totalVotes, majority
//                    );
//                }
//            }
//        }finally{
//            lock.writeLock().unlock();
//        }
//        if (becameLeader) {
//            log.info("[Node {}] Stopping election timer", nodeId);
//            timeService.stopElectionTimer();
//
//            log.info("[Node {}] Starting leader heartbeat timer", nodeId);
//            timeService.resetHeartbeatTimer();
//
//        } else if (becameFollower) {
//            log.info("[Node {}] Resetting election timer after higher term", nodeId);
//
//            timeService.resetElectionTimer();
//
//        } else if (retryElection) {
//            log.info("[Node {}] Resetting election timer after failed election", nodeId);
//            timeService.resetElectionTimer();
//        }
//    }






