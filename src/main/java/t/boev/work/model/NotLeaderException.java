package t.boev.work.model;

public class NotLeaderException extends RuntimeException {
    public NotLeaderException(Integer leaderId) {
        super("Not leader; leaderId=" + (leaderId == null ? "unknown" : leaderId));
    }
}
