package t.boev.work.controller;

import io.swagger.v3.oas.annotations.Hidden;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import reactor.core.publisher.Mono;
import t.boev.work.model.NotLeaderException;
import t.boev.work.model.dto.*;
import t.boev.work.model.node.RaftNode;
import t.boev.work.service.RaftService;

@Hidden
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
    public AddEntryResponse addEntry(@RequestBody AddEntryRequest request) {
        try{
            return raftService.addEntry(request.command());
        } catch (NotLeaderException e){
            throw new ResponseStatusException(HttpStatus.CONFLICT,  e.getMessage());
        } catch (IllegalArgumentException e){
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, e.getMessage());
        }
    }

    @GetMapping("/show-log")
    public Mono<ShowLogResponse> showLog() {
        return raftService.showLog();
    }
}