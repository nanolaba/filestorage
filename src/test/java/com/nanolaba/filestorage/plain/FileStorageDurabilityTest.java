package com.nanolaba.filestorage.plain;

import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.NonWritableChannelException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a save forces to the disk: the data before the rename and the directories after it, the latter not on Windows.
 * The system is a field of the storage, so both ways are checked on every system.
 */
class FileStorageDurabilityTest {

    @TempDir
    Path tempDir;

    /**
     * A storage that opens its directories as recording channels, or fails to open them as the test says.
     */
    private final class RecordingStorage extends FileStorage {

        final List<String> events = new ArrayList<>();
        RuntimeException openFailure;
        IOException openIoFailure;

        RecordingStorage(boolean windows) throws Exception {
            this.windows = windows;
            setRootDirectory(tempDir.toString());
            init();
        }

        @Override
        FileChannel openDirectory(Path directory) throws IOException {
            events.add("open " + (directory.equals(tempDir) ? "<root>"
                    : tempDir.relativize(directory).toString().replace(File.separatorChar, '/')));
            if (openFailure != null) {
                throw openFailure;
            }
            if (openIoFailure != null) {
                throw openIoFailure;
            }
            return new RecordingChannel(events);
        }
    }

    @Test
    void theDataOfAFileIsForcedWithItsMetadata() throws Exception {
        List<String> events = new ArrayList<>();

        new FileStorage().forceFile(new RecordingChannel(events));

        assertEquals(List.of("force true"), events);
    }

    @Test
    void aDirectoryIsForcedOutsideWindows() throws Exception {
        RecordingStorage storage = new RecordingStorage(false);

        storage.forceDirectory(tempDir.resolve("123"));

        assertEquals(List.of("open 123", "force true", "close"), storage.events);
    }

    @Test
    void aDirectoryIsNotOpenedOnWindows() throws Exception {
        RecordingStorage storage = new RecordingStorage(true);

        storage.forceDirectory(tempDir.resolve("123"));

        assertEquals(List.of(), storage.events);
    }

    @Test
    void theStorageKnowsTheSystemItRunsOn() {
        assertEquals(System.getProperty("os.name").startsWith("Windows"), new FileStorage().windows);
    }

    /**
     * Opened for reading, as a directory can be opened outside Windows; a regular file stands for it here, which can
     * be opened on every system.
     */
    @Test
    void aDirectoryIsOpenedForReading() throws Exception {
        Path file = Files.writeString(tempDir.resolve("entries"), "abc");

        try (FileChannel channel = new FileStorage().openDirectory(file)) {
            ByteBuffer buffer = ByteBuffer.allocate(8);
            assertEquals(3, channel.read(buffer));
            assertEquals("abc", new String(buffer.array(), 0, 3, StandardCharsets.UTF_8));
            assertThrows(NonWritableChannelException.class, () -> channel.write(ByteBuffer.wrap(new byte[1])));
        }
    }

    @Test
    void theDirectoriesCreatedForAFileAreForcedUpToTheRoot() throws Exception {
        RecordingStorage storage = new RecordingStorage(false);

        storage.save(1234567L, bytes("a"));
        storage.events.add("saved");
        storage.save(1234568L, bytes("b"));

        assertEquals(List.of(
                "open 123/456", "force true", "close",
                "open 123", "force true", "close",
                "open <root>", "force true", "close",
                "saved",
                "open 123/456", "force true", "close"), storage.events);
    }

    @Test
    void onWindowsASaveForcesNoDirectory() throws Exception {
        RecordingStorage storage = new RecordingStorage(true);

        storage.save(1234567L, bytes("a"));

        assertEquals(List.of(), storage.events);
        assertEquals("a", text(storage.readAsStream(1234567L)));
    }

    /**
     * The file is saved by then: a file system that can't force a directory is logged once, and not tried again.
     */
    @Test
    void aDirectoryThatCantBeForcedIsLoggedOnce() throws Exception {
        RecordingStorage storage = new RecordingStorage(false);
        storage.openIoFailure = new IOException("no directories here");

        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            storage.save(1L, bytes("a"));
            storage.save(2L, bytes("b"));
            entries = memory.getEntries(FileStorage.class);
        }

        assertEquals(List.of("open <root>"), storage.events);
        assertEquals(1, entries.size(), entries.toString());
        LogEntry warning = entries.get(0);
        assertEquals(LogEntry.LogEntryLevel.WARN, warning.getLevel());
        assertSame(FileStorage.class, warning.getSourceClass());
        assertSame(storage.openIoFailure, warning.getThrowable());
        assertEquals("Can't write the directories of the storage " + tempDir + " to the disk; a file saved just "
                + "before a power loss may be lost", warning.getFormattedMessage());
        assertEquals("a", text(storage.readAsStream(1L)));
        assertEquals("b", text(storage.readAsStream(2L)));
    }

    @Test
    void anUncheckedFailureToForceIsLoggedToo() throws Exception {
        RecordingStorage storage = new RecordingStorage(false);
        storage.openFailure = new UnsupportedOperationException("no channels for directories");

        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            storage.save(1L, bytes("a"));
            entries = memory.getEntries(FileStorage.class);
        }

        assertEquals(1, entries.size(), entries.toString());
        assertSame(storage.openFailure, entries.get(0).getThrowable());
        assertTrue(storage.isExists(1L));
    }
}
