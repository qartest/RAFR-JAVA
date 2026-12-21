package t.boev.work.model.dto;

import java.net.URI;

public record Replication(int peerId, URI uri, AppendEntriesRequest request) {}