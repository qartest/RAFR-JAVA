package t.boev.work.model.node;

import t.boev.work.model.dto.AddEntryResponse;

import java.util.concurrent.CompletableFuture;

public  record PendingCommit(
        long index,
        long term,
        CompletableFuture<AddEntryResponse> future
) {}