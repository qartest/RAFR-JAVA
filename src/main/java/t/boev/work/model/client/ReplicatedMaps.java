package t.boev.work.model.client;

import java.math.BigDecimal;
import java.util.*;

/**
 * Ordinary HashMaps, not a separate worker or framework.
 * All access is under RaftNode's lock. Only committed commands call apply().
 */
public final class ReplicatedMaps {
    private final Map<String, Object> values = new HashMap<>();
    private final Map<String, Lease> leases = new HashMap<>();
    private final Set<Owner> retired = new HashSet<>();

    private record Owner(String key, String ownerId) {}
    private record Lease(String ownerId, long ttl, long version, long deadline) {}

    public ClientReply get(String key) {
        return values.containsKey(key) ? ClientReply.value(key, values.get(key))
                : ClientReply.error(404, "not_found");
    }

    /** Leader calculates expiry using its own monotonic clock, before logging. */
    public ClientCommand prepareLease(ClientCommand command, long now) {
        Lease old = leases.get(command.key());
        long observed = old == null ? 0 : old.version();
        long expired = old != null && now - old.deadline() >= 0 ? old.version() : 0;
        return command.withLeaseVersions(expired, observed);
    }

    /** After a new leader's committed NoOp: wait a full TTL again, conservatively. */
    public void resetLeaseDeadlines(long now) {
        leases.replaceAll((key, old) ->
                new Lease(old.ownerId(), old.ttl(), old.version(), now + old.ttl()));
    }

    public ClientReply apply(ClientCommand command, long index, long now) {
        String key = command.key();
        switch (command.type()) {
            case NO_OP:
            case LEGACY:
                return ClientReply.applied(index);
            case PUT:
                values.put(key, command.value());
                return ClientReply.applied(index);
            case CAS:
                if (!values.containsKey(key)) return ClientReply.error(404, "not_found");
                if (!jsonEquals(values.get(key), command.expected()))
                    return ClientReply.error(412, "mismatch");
                values.put(key, command.value());
                return ClientReply.applied(index);
            case LOCK:
            case RELEASE:
                return applyLease(command, index, now);
            default:
                throw new IllegalStateException("Unknown command type");
        }
    }

    private ClientReply applyLease(ClientCommand command, long index, long now) {
        String key = command.key();
        Owner owner = new Owner(key, command.ownerId());
        Lease old = leases.get(key);

        // Only the replicated, version-checked expiration decision changes state.
        // Never compare replica-local clocks when deciding whether a command succeeds.
        if (old != null && command.expireVersion() == old.version()) {
            retired.add(new Owner(key, old.ownerId()));
            leases.remove(key);
            old = null;
        }

        if (command.type() == ClientCommand.Type.LOCK) {
            if (retired.contains(owner)) return ClientReply.error(412, "owner_retired");
            if (old != null && !old.ownerId().equals(command.ownerId()))
                return ClientReply.error(412, "lease_held");
            // A lost response to a shorter renewal must not shorten the previous grant.
            long recoveryTtl = old == null ? command.ttlNanos() : Math.max(old.ttl(), command.ttlNanos());
            long remaining = old == null ? 0 : Math.max(0, old.deadline() - now);
            long deadline = now + Math.max(remaining, command.ttlNanos());
            leases.put(key, new Lease(command.ownerId(), recoveryTtl, index, deadline));
            return ClientReply.applied(index);
        }

        if (old == null || !old.ownerId().equals(command.ownerId()))
            return ClientReply.error(412, "owner_retired");
        if (old.version() != command.observedVersion())
            return ClientReply.error(412, "lease_changed");
        leases.remove(key);
        retired.add(owner);
        return ClientReply.applied(index);
    }

    /** Structural JSON equality: map order irrelevant, array order significant,
     * numeric values compared mathematically; Boolean never equals Number. */
    public static boolean jsonEquals(Object a, Object b) {
        if (a == b) return true;
        if (a == null || b == null) return false;
        if (a instanceof Number x && b instanceof Number y)
            return new BigDecimal(x.toString()).compareTo(new BigDecimal(y.toString())) == 0;
        if (a instanceof Map<?, ?> x && b instanceof Map<?, ?> y) {
            if (!x.keySet().equals(y.keySet())) return false;
            for (Object key : x.keySet()) if (!jsonEquals(x.get(key), y.get(key))) return false;
            return true;
        }
        if (a instanceof List<?> x && b instanceof List<?> y) {
            if (x.size() != y.size()) return false;
            for (int i = 0; i < x.size(); i++) if (!jsonEquals(x.get(i), y.get(i))) return false;
            return true;
        }
        return a.equals(b);
    }
}
