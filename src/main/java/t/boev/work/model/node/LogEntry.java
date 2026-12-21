package t.boev.work.model.node;

import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class LogEntry {
    private Command command;
    private long term;
}
