package t.boev.work.model.dto;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.Setter;
import t.boev.work.model.node.LogEntry;

import java.util.List;

@Getter
@Setter
@AllArgsConstructor
public class AppendEntriesRequest {
    int leaderId;
    long term;
    long prevLogIndex;
    long prevLogTerm;
    List<LogEntry> logs;
    long leaderCommit;
}
