package t.boev.work.model.node;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.Setter;
import t.boev.work.model.client.ClientCommand;

public record LogEntry(
        ClientCommand command,
        long term
) {
    public ClientCommand getCommand() {
        return command;
    }

    public long getTerm() {
        return term;
    }
}
