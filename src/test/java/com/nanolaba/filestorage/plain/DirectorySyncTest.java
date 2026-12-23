package com.nanolaba.filestorage.plain;

import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
import java.nio.channels.FileChannel;
import java.nio.channels.NonWritableChannelException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * How the names of new files get to the disk. The system is a field, so both ways are checked on every system.
 */
class DirectorySyncTest {

    @TempDir
    Path tempDir;

    private final List<String> events = new ArrayList<>();

    private final class Recording extends DirectorySync {

        IOException ioFailure;
        RuntimeException failure;
        int interrupts;

        Recording(boolean windows) {
            this.windows = windows;
        }

        @Override
        FileChannel open(Path directory) throws IOException {
            assertEquals(tempDir, directory);
            events.add("open");
            if (interrupts > 0) {
                interrupts--;
                Thread.currentThread().interrupt();
                throw new ClosedByInterruptException();
            }
            assertFalse(Thread.currentThread().isInterrupted(), "the interrupt would close the channel");
            if (ioFailure != null) {
                throw ioFailure;
            }
            if (failure != null) {
                throw failure;
            }
            return new RecordingChannel(events);
        }
    }

    @Test
    void theSystemIsKnown() {
        assertEquals(System.getProperty("os.name").startsWith("Windows"), new DirectorySync().windows);
    }

    /**
     * A regular file stands for the directory, which can't be opened on Windows.
     */
    @Test
    void aDirectoryIsOpenedForReading() throws Exception {
        Path file = Files.writeString(tempDir.resolve("entries"), "abc");

        try (FileChannel channel = new DirectorySync().open(file)) {
            ByteBuffer buffer = ByteBuffer.allocate(8);
            assertEquals(3, channel.read(buffer));
            assertEquals("abc", new String(buffer.array(), 0, 3, StandardCharsets.UTF_8));
            assertThrows(NonWritableChannelException.class, () -> channel.write(ByteBuffer.wrap(new byte[1])));
        }
    }

    @Test
    void aDirectoryIsForcedExceptOnWindows() {
        new Recording(true).force(tempDir);
        assertEquals(List.of(), events);

        new Recording(false).force(tempDir);
        assertEquals(List.of("open", "force true", "close"), events);
    }

    /**
     * The files are saved by then: a file system that can't force a directory is logged once and not tried again.
     */
    @Test
    void aFailureIsLoggedOnce() {
        Recording broken = new Recording(false);
        broken.ioFailure = new IOException("no directories here");
        Recording unsupported = new Recording(false);
        unsupported.failure = new UnsupportedOperationException("no channels for directories");

        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            broken.force(tempDir);
            broken.force(tempDir);
            unsupported.force(tempDir);
            unsupported.force(tempDir);
            entries = memory.getEntries(DirectorySync.class);
        }

        assertEquals(List.of("open", "open"), events);
        assertEquals(2, entries.size(), entries.toString());
        assertEquals(LogEntry.LogEntryLevel.WARN, entries.get(0).getLevel());
        assertEquals("Can't write the directory " + tempDir + " to the disk; a file saved just before a power loss may "
                + "be lost", entries.get(0).getFormattedMessage());
        assertSame(broken.ioFailure, entries.get(0).getThrowable());
        assertSame(unsupported.failure, entries.get(1).getThrowable());
    }

    @Test
    void anInterruptedThreadForcesTheDirectoryToo() {
        Recording storage = new Recording(false);
        storage.interrupts = 1;

        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            storage.force(tempDir);
            entries = memory.getEntries(DirectorySync.class);
        } finally {
            assertTrue(Thread.interrupted(), "the interrupt is left to the caller");
        }

        assertEquals(List.of("open", "open", "force true", "close"), events);
        assertEquals(List.of(), entries);
        storage.force(tempDir);
        assertFalse(Thread.interrupted());
    }
}
