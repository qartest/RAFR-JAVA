package t.boev.work.controller;

import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;
import t.boev.work.model.dto.AppendEntriesRequest;
import t.boev.work.model.dto.AppendEntriesResponse;
import t.boev.work.model.dto.VoteRequest;
import t.boev.work.model.dto.VoteResponse;
import t.boev.work.model.node.RaftNode;
import t.boev.work.service.RaftService;

@RestController
@RequestMapping("/raft")
@RequiredArgsConstructor
public class RaftController {
    private final RaftService raftService;

    @PostMapping("/request-vote")
    public Mono<VoteResponse> requestVote(@RequestBody VoteRequest request) {
        return raftService.onVote(request);
    }

    @PostMapping("/append-entries")
    public Mono<AppendEntriesResponse> appendEntries(@RequestBody AppendEntriesRequest request) {
        return raftService.onAppendEntries(request);
    }

    @PostMapping("/add-entries")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Mono<AddEntryResponse> addEntry(@RequestBody AddEntryRequest request) {
        return raftService.addEntry(request)
                .onErrorMap(RaftNode.NotLeaderException.class, error ->
                        new ResponseStatusException(HttpStatus.CONFLICT, error.getMessage()))
                .onErrorMap(IllegalArgumentException.class, error ->
                        new ResponseStatusException(HttpStatus.BAD_REQUEST, error.getMessage()));
    }

    @GetMapping("/show-log")
    public Mono<ShowLogResponse> showLog() {
        return raftService.showLog();
    }
}