package t.boev.work.model.dto;

import lombok.Getter;
import lombok.Setter;
import t.boev.work.model.node.LogEntry;

@Getter
@Setter
public class LogEntryResponse {
    private String command;
    private long term;
    private long id;
}
