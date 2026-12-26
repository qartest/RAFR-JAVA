package t.boev.work.model.client;

import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

/** JSON at the API and storage boundaries only, never for in-memory LogEntry. */
public final class CommandCodec {
    private static final String PREFIX = "@kv:";
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)
            .enable(DeserializationFeature.USE_BIG_INTEGER_FOR_INTS)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    private CommandCodec() {}

    // Keep the previous RaftStore binary format compatible.
    public static String encode(ClientCommand command) {
        return PREFIX + JSON.writeValueAsString(command);
    }

    /** Reads both old plain debug strings and structured stored commands. */
    public static ClientCommand decode(String s) {
        ClientCommand command = s.startsWith(PREFIX)
                ? JSON.readValue(s.substring(PREFIX.length()), ClientCommand.class)
                : ClientCommand.legacy(s);
        if (command == null || !command.valid())
            throw new IllegalArgumentException("Invalid stored command");
        return command;
    }

    /** The old diagnostic ShowLogResponse still expects a String. */
    public static String debugText(ClientCommand command) {
        return command.type() == ClientCommand.Type.LEGACY
                ? (String) command.value() : JSON.writeValueAsString(command);
    }

    public static Object parseBody(String s) {
        return JSON.readValue(s, Object.class);
    }
}
