package t.boev.work.model.dto;

import t.boev.work.model.node.NodeState;

import java.util.List;

public record ShowLogResponse(int nodeId, Integer leaderId, NodeState state,
                              long currentTerm, long commitIndex, long lastApplied,
                              List<IndexedEntry> logs) {
    public record IndexedEntry(long index, long term, String command, boolean committed) {}
}

