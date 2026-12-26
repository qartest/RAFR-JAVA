package t.boev.work.model.node;

import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import t.boev.work.config.RaftNetworkConfig;
import t.boev.work.model.NotLeaderException;
import t.boev.work.model.dto.*;
import t.boev.work.model.client.*;
import java.io.IOException;
import t.boev.work.service.TimeService;

import java.net.URI;
import java.util.*;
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

    private final ReplicatedMaps maps = new ReplicatedMaps();
    private final Map<Long, ClientReply> appliedResults = new HashMap<>();
    private long leaderNoOpIndex = 0;
    private static final long APPLY_TIMEOUT_NANOS = 1_000_000_000L;
    private RaftStore store;
    private boolean storageFailed;

    private final Map<Integer, Replication> inFlight = new HashMap<>(); // нужно, чтобы не было нескольких отправок, одному узлу, так как мы обновляем таймер еще до получения всех ответов, то мы можем несколько раз отправить heartbeat не получив ответа, а потом получить несколько ответов.

    private final RaftNetworkConfig raftNetworkConfig;
    private final TimeService timeService;


    @PostConstruct
    public void initMajority(){
        int clusterSize = raftNetworkConfig.getHosts().size() + 1;
        majority = clusterSize / 2 + 1;
        nodeId = raftNetworkConfig.getSelf().id();
        store = new RaftStore(nodeId);
        try {
            RaftStore.Snapshot saved = store.load();
            currentTerm = saved.term();
            votedFor = saved.votedFor();
            logs = new ArrayList<>(saved.logs());
        } catch (IOException e) {
            throw new IllegalStateException("Cannot load Raft state", e);
        }
    }

    private void ensureStorageHealthy() {
        if (storageFailed) throw new IllegalStateException("Raft storage failed; restart required");
    }

    private void persistState() {
        ensureStorageHealthy();
        try {
            store.save(currentTerm, votedFor, logs);
        } catch (IOException e) {
            storageFailed = true;
            state = NodeState.FOLLOWER;
            leaderId = null;
            timeService.stopHeartbeatTimer();
            timeService.stopElectionTimer();
            throw new IllegalStateException("Cannot persist Raft state", e);
        }
    }

    private long lastLogIndex() { return logs.size(); }
    private long termAt(long index) {
        return index == 0 ? 0 : logs.get(Math.toIntExact(index - 1)).term();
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
            persistState();
        }
        state = NodeState.FOLLOWER;
        leaderNoOpIndex = 0;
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
        logs.add(new LogEntry(ClientCommand.noOp(), currentTerm));
        leaderNoOpIndex = lastLogIndex();
        persistState();
        if (majority == 1) advanceCommitIndex();
        timeService.stopElectionTimer();
        timeService.resetHeartbeatTimer();
        log.info("[Node {}] *** BECAME LEADER *** term={}, votes={}/{}, lastLogIndex={}, nextIndex={}",
                nodeId, currentTerm, votes.size(), majority, lastLogIndex(), nextIndex);
    }


    public List<Replication> createRequests() {
        lock.writeLock().lock();
        try {
            ensureStorageHealthy();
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
            ensureStorageHealthy();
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
                applyCommittedEntries();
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
            ensureStorageHealthy();
            if (state == NodeState.LEADER) return Optional.empty();
            currentTerm++;
            state = NodeState.CANDIDATE;
            leaderId = null;
            votedFor = nodeId;
            votes.clear();
            votes.add(nodeId);
            persistState();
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
            ensureStorageHealthy();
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
                entries.add(new ShowLogResponse.IndexedEntry(index, entry.term(),
                        CommandCodec.debugText(entry.command()), index <= commitIndex));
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
            ensureStorageHealthy();
            if (state != NodeState.LEADER) {
                throw new NotLeaderException(leaderId);
            }

            term = currentTerm;

            logs.add(new LogEntry(ClientCommand.legacy(command), term));
            persistState();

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





    /** Apply on BOTH leader and follower, in log order, under writeLock. */
    private void applyCommittedEntries() {
        while (lastApplied < commitIndex) {
            long index = lastApplied + 1;
            ClientCommand cmd = logs.get(Math.toIntExact(index - 1)).command();

            ClientReply result = maps.apply(cmd, index, System.nanoTime());

            if (cmd.type() != ClientCommand.Type.NO_OP
                    && cmd.type() != ClientCommand.Type.LEGACY) {
                appliedResults.put(index, result);
            }
            lastApplied = index;
            if (state == NodeState.LEADER && index == leaderNoOpIndex) {
                maps.resetLeaseDeadlines(System.nanoTime());
            }
        }
    }

    /** Must be called under readLock or writeLock. */
    private ClientReply redirectIfFollower() {
        if (storageFailed) return ClientReply.error(503, "leader_unknown");
        if (state == NodeState.LEADER) return null;
        URI known = leaderId == null ? null : raftNetworkConfig.getHosts2().get(leaderId);
        return known == null ? ClientReply.error(503, "leader_unknown") : ClientReply.redirect(known);
    }

    public ClientReply clientRead(String key) {
        lock.readLock().lock();
        try {
            ClientReply redirect = redirectIfFollower();
            return redirect != null ? redirect : maps.get(key);
        } finally {
            lock.readLock().unlock();
        }
    }

    /** Submit under writeLock, wait on HTTP worker with no lock held during sleep. */
    public ClientReply clientWrite(ClientCommand command) {
        if (command == null || !command.valid()
                || command.type() == ClientCommand.Type.NO_OP
                || command.type() == ClientCommand.Type.LEGACY) {
            throw new IllegalArgumentException("Invalid client command");
        }
        final long index;
        final long term;
        final ClientCommand submitted;

        lock.writeLock().lock();
        try {
            ClientReply redirect = redirectIfFollower();
            if (redirect != null) return redirect;
            if (command.leaseOperation()) {
                // A new leader must first apply its own NoOp and reconstruct leases.
                if (leaderNoOpIndex == 0 || lastApplied < leaderNoOpIndex)
                    return ClientReply.error(503, "leader_not_ready");
                command = maps.prepareLease(command, System.nanoTime());
            }
            submitted = command;
            term = currentTerm;
            logs.add(new LogEntry(submitted, term));
            index = lastLogIndex();
            persistState();
            if (majority == 1) advanceCommitIndex();
        } finally {
            lock.writeLock().unlock();
        }

        long started = System.nanoTime();
        for (;;) {
            lock.readLock().lock();
            try {
                boolean sameEntry = index <= lastLogIndex()
                        && termAt(index) == term
                        && Objects.equals(logs.get(Math.toIntExact(index - 1)).command(), submitted);
                if (!sameEntry) return ClientReply.error(409, "entry_lost");
                if (lastApplied >= index) {
                    ClientReply result = appliedResults.get(index);
                    if (result != null) return result;
                    return ClientReply.error(409, "entry_lost");
                }
                if (state != NodeState.LEADER || currentTerm != term)
                    return ClientReply.error(409, "entry_lost");
                if (System.nanoTime() - started >= APPLY_TIMEOUT_NANOS)
                    return ClientReply.error(503, "apply_timeout");
            } finally {
                lock.readLock().unlock();
            }

            try {
                Thread.sleep(10);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return ClientReply.error(503, "apply_timeout");
            }
        }
    }

    /** Legacy client_openapi.json: local PUT history, excluding service commands. */
    public List<Map<String, Object>> clientLog() {
        lock.readLock().lock();
        try {
            List<Map<String, Object>> result = new ArrayList<>();
            for (LogEntry entry : logs) {
                ClientCommand cmd = entry.command();
                if (cmd.type() != ClientCommand.Type.PUT) continue;
                Map<String, Object> pair = new LinkedHashMap<>();
                pair.put("key", cmd.key());
                pair.put("value", cmd.value());
                result.add(pair);
            }
            return result;
        } finally {
            lock.readLock().unlock();
        }
    }

    public VoteResponse vote(VoteRequest request){
        lock.writeLock().lock();
        try{
            ensureStorageHealthy();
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
                if (!Objects.equals(votedFor, request.getCandidateId())) {
                    votedFor = request.getCandidateId();
                    persistState();
                }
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
            ensureStorageHealthy();
            if (request.getTerm() < currentTerm) return appendResult(false, -1);

            becomeFollower(request.getTerm(), request.getLeaderId());
            timeService.resetElectionTimer();

            long prev = request.getPrevLogIndex();
            List<LogEntry> incoming = request.getLogs();

            if (prev < 0 || incoming == null || request.getLeaderCommit() < 0
                    || (prev == 0 && request.getPrevLogTerm() != 0)) {
                return appendResult(false, -1);
            }
            for (LogEntry entry : incoming) {
                if (entry == null || entry.term() < 0 || entry.term() > request.getTerm()
                        || entry.command() == null || !entry.command().valid()) {
                    return appendResult(false, -1);
                }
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

            boolean changed = false;
            long index = prev + 1;
            for (LogEntry entry : incoming) {
                if (index <= lastLogIndex()) { // тут смотрим на индекс и от него пляшем
                    if (termAt(index) != entry.term()) { // ищем конфликтные записи
                        if (index <= commitIndex) return appendResultFalse(false); // не удаляем подтвержденые записи
                        logs.subList(Math.toIntExact(index - 1), logs.size()).clear(); // удаляю не нужное
                        logs.add(entry);
                        changed = true;
                    } else if (!Objects.equals(logs.get(Math.toIntExact(index - 1)).command(), entry.command())) {// тут термы совпадают но записи нет

                        return appendResultFalse(false);
                    }
                } else {
                    logs.add(entry);
                    changed = true;
                }
                index++;
            }

            if (changed) persistState();
            commitIndex = Math.max(commitIndex,
                    Math.min(request.getLeaderCommit(), prev + incoming.size())); // commitIndex никогда не уменшьшается, и берем минимум из подтвежденного.
            applyCommittedEntries();
            if (incoming.isEmpty()) {
                log.trace(
                        "[Node {}] Heartbeat accepted: leader={}, term={}, commitIndex={}",
                        nodeId, request.getLeaderId(), currentTerm, commitIndex
                );
            } else {
                log.debug(
                        "[Node {}] AppendEntries accepted: leader={}, term={}, entries={}, commitIndex={}",
                        nodeId, request.getLeaderId(), currentTerm,
                        incoming.size(), commitIndex
                );
            }
            return appendResultGood(true);
        } finally { lock.writeLock().unlock(); }
    }

    private AppendEntriesResponse appendResultGood(boolean success) {
        return appendResult(success, -2);
    }
    private AppendEntriesResponse appendResultFalse(boolean success){
        return appendResult(success, -1);
    }
}
