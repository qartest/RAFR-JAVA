package t.boev.work.model.client;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.*;

/** Internal Raft command. JSON values remain JSON, not converted to strings. */
public record ClientCommand(Type type, String id, String key, Object value,
                            Object expected, String ownerId, long ttlNanos,
                            long expireVersion, long observedVersion) {
    public enum Type { PUT, CAS, LOCK, RELEASE, NO_OP, LEGACY }

    // Make nested JSON immutable and numeric equality independent of wire types
    // (e.g. BigInteger(1) vs BigDecimal("1.0")).
    public ClientCommand {
        value = canonicalJson(value);
        expected = canonicalJson(expected);
    }

    private static Object canonicalJson(Object object) {
        if (object == null || object instanceof String || object instanceof Boolean)
            return object;
        if (object instanceof Number number)
            return new BigDecimal(number.toString()).stripTrailingZeros();
        if (object instanceof List<?> list) {
            List<Object> copy = new ArrayList<>();
            for (Object item : list) copy.add(canonicalJson(item));
            return Collections.unmodifiableList(copy);
        }
        if (object instanceof Map<?, ?> map) {
            Map<String, Object> copy = new LinkedHashMap<>();
            for (var entry : map.entrySet()) {
                if (!(entry.getKey() instanceof String key))
                    throw new IllegalArgumentException("Expected a JSON object key");
                copy.put(key, canonicalJson(entry.getValue()));
            }
            return Collections.unmodifiableMap(copy);
        }
        throw new IllegalArgumentException("Expected JSON value");
    }

    public static ClientCommand put(String key, Object value) {
        return new ClientCommand(Type.PUT, uuid(), key, value, null, null, 0, 0, 0);
    }
    public static ClientCommand cas(String key, Object expected, Object value) {
        return new ClientCommand(Type.CAS, uuid(), key, value, expected, null, 0, 0, 0);
    }
    public static ClientCommand lock(String key, String ownerId, long ttlNanos) {
        return new ClientCommand(Type.LOCK, uuid(), key, null, null, ownerId, ttlNanos, 0, 0);
    }
    public static ClientCommand release(String key, String ownerId) {
        return new ClientCommand(Type.RELEASE, uuid(), key, null, null, ownerId, 0, 0, 0);
    }
    public static ClientCommand noOp() {
        return new ClientCommand(Type.NO_OP, uuid(), null, null, null, null, 0, 0, 0);
    }
    /** Preserve old test /raft/add-entries String commands as non-KV entries.
     * Deterministic ID so old on-disk strings migrate identically on every node. */
    public static ClientCommand legacy(String text) {
        String id = "legacy-" + UUID.nameUUIDFromBytes(text.getBytes(StandardCharsets.UTF_8));
        return new ClientCommand(Type.LEGACY, id, null, text, null, null, 0, 0, 0);
    }

    public boolean valid() {
        if (type == null || id == null || id.isBlank()
                || expireVersion < 0 || observedVersion < 0) return false;
        return switch (type) {
            case NO_OP -> true;
            case LEGACY -> value instanceof String;
            case PUT, CAS -> key != null;
            case LOCK -> key != null && !key.isEmpty() && ownerId != null
                    && !ownerId.isEmpty() && ttlNanos > 0 && ttlNanos <= 86_400_000_000_000L;
            case RELEASE -> key != null && !key.isEmpty() && ownerId != null && !ownerId.isEmpty();
        };
    }

    public boolean leaseOperation() { return type == Type.LOCK || type == Type.RELEASE; }

    public ClientCommand withLeaseVersions(long expired, long observed) {
        return new ClientCommand(type, id, key, value, expected, ownerId, ttlNanos, expired, observed);
    }
    private static String uuid() { return UUID.randomUUID().toString(); }
}
