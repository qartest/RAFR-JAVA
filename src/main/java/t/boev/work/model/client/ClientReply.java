package t.boev.work.model.client;

import java.net.URI;
import java.util.LinkedHashMap;
import java.util.Map;

/** HTTP-neutral result; leaderBase is used only for 307. */
public record ClientReply(int status, Object body, URI leaderBase) {
    public static ClientReply applied(long index) {
        return new ClientReply(200, Map.of("leader_log_index", index), null);
    }
    public static ClientReply value(String key, Object value) {
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("key", key);
        body.put("value", value); // JSON null is a legitimate stored value
        return new ClientReply(200, body, null);
    }
    public static ClientReply error(int status, String error) {
        return new ClientReply(status, Map.of("error", error), null);
    }
    public static ClientReply redirect(URI leaderBase) {
        return new ClientReply(307, null, leaderBase);
    }
}
