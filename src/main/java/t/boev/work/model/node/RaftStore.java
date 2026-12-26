package t.boev.work.model.node;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import t.boev.work.model.client.CommandCodec;

/** Minimal stable storage for currentTerm, votedFor and log; one file per node. */
final class RaftStore {
    private static final int MAGIC = 0x52414654;
    private static final int FORMAT = 1;
    private final Path file;

    record Snapshot(long term, Integer votedFor, List<LogEntry> logs) {}

    RaftStore(int nodeId) {
        String directory = System.getProperty("raft.data.dir",
                System.getenv().getOrDefault("RAFT_DATA_DIR", "raft-data"));
        file = Path.of(directory).toAbsolutePath().resolve("node-" + nodeId + ".bin");
    }

    Snapshot load() throws IOException {
        if (Files.notExists(file)) return new Snapshot(0, null, new ArrayList<>());
        try (DataInputStream in = new DataInputStream(new BufferedInputStream(Files.newInputStream(file)))) {
            if (in.readInt() != MAGIC || in.readInt() != FORMAT) throw new IOException("Unknown Raft state format");
            long term = in.readLong();
            Integer votedFor = in.readBoolean() ? in.readInt() : null;
            int size = in.readInt();
            if (term < 0 || size < 0) throw new IOException("Invalid Raft state");
            List<LogEntry> entries = new ArrayList<>();
            for (int i = 0; i < size; i++) {
                long entryTerm = in.readLong();
                int n = in.readInt();
                if (entryTerm < 0 || entryTerm > term || n < 0)
                    throw new IOException("Invalid log entry");
                byte[] bytes = in.readNBytes(n);
                if (bytes.length != n) throw new EOFException("Incomplete Raft log");
                try {
                    entries.add(new LogEntry(
                            CommandCodec.decode(new String(bytes, StandardCharsets.UTF_8)), entryTerm));
                } catch (RuntimeException e) {
                    throw new IOException("Cannot decode stored Raft command", e);
                }
            }
            if (in.read() != -1) throw new IOException("Unexpected trailing bytes");
            return new Snapshot(term, votedFor, entries);
        }
    }

    void save(long term, Integer votedFor, List<LogEntry> logs) throws IOException {
        Files.createDirectories(file.getParent());
        Path tmp = Files.createTempFile(file.getParent(), "raft-", ".tmp");
        try {
            try (FileOutputStream stream = new FileOutputStream(tmp.toFile());
                 DataOutputStream out = new DataOutputStream(new BufferedOutputStream(stream))) {
                out.writeInt(MAGIC);
                out.writeInt(FORMAT);
                out.writeLong(term);
                out.writeBoolean(votedFor != null);
                if (votedFor != null) out.writeInt(votedFor);
                out.writeInt(logs.size());
                for (LogEntry entry : logs) {
                    byte[] bytes = CommandCodec.encode(entry.command()).getBytes(StandardCharsets.UTF_8);
                    out.writeLong(entry.term());
                    out.writeInt(bytes.length);
                    out.write(bytes);
                }
                out.flush();
                stream.getFD().sync();
            }
            // Fail closed on filesystems without atomic replacement.
            Files.move(tmp, file, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(tmp);
        }
    }
}
