package t.boev.work.model.client;

import java.util.UUID;

/** Internal Raft command. JSON values remain JSON, not converted to strings. */
public record ClientCommand(Type type, String id, String key, Object value,
                            Object expected, String ownerId, long ttlNanos,
                            long expireVersion, long observedVersion) {
    public enum Type { PUT, CAS, LOCK, RELEASE, NO_OP }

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
    public boolean leaseOperation() { return type == Type.LOCK || type == Type.RELEASE; }

    public ClientCommand withLeaseVersions(long expired, long observed) {
        return new ClientCommand(type, id, key, value, expected, ownerId, ttlNanos, expired, observed);
    }
    private static String uuid() { return UUID.randomUUID().toString(); }
}
