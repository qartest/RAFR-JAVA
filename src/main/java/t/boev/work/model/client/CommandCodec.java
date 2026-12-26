package t.boev.work.model.client;

import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/** Keeps the existing LogEntry(String command, long term) and internal RPC format. */
public final class CommandCodec {
    private static final String PREFIX = "@kv:";
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .enable(DeserializationFeature.USE_BIG_INTEGER_FOR_INTS)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    private CommandCodec() {}
    public static boolean isClientCommand(String s) { return s != null && s.startsWith(PREFIX); }

    public static String encode(ClientCommand command) {
        return PREFIX + JSON.writeValueAsString(command);
    }
    public static ClientCommand decode(String s) {
        return JSON.readValue(s.substring(PREFIX.length()), ClientCommand.class);
    }
    public static Object parseBody(String s) {
        return JSON.readValue(s, Object.class);
    }
}
