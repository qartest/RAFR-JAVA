package t.boev.work.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import t.boev.work.model.client.ClientCommand;
import t.boev.work.model.client.ClientReply;
import t.boev.work.model.node.RaftNode;

import java.util.List;
import java.util.Map;

@Service
@RequiredArgsConstructor
@Slf4j
public class ClientService {
    private final RaftNode node;

    public ClientReply write(ClientCommand command) {
        try {
            return node.clientWrite(command);
        } catch (IllegalStateException e) {
            log.error("Cannot confirm client write", e);
            return ClientReply.error(503, "apply_timeout");
        }
    }

    public ClientReply get(String key) { return node.clientRead(key); }
    public List<Map<String, Object>> getLog() { return node.clientLog(); }
}
