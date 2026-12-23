package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StorageException;
import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedByInterruptException;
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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a {@link RecordStorage} forces to the disk, and what is left when that fails. The system is a field of the
 * storage, so both ways are checked on every system.
 */
class RecordStorageDurabilityTest {

    @TempDir
    Path tempDir;

    private final List<String> events = new ArrayList<>();

    private final class Recording extends RecordStorage {

        IOException fileFailure;
        IOException directoryFailure;
        int directoryInterrupts;

        Recording(boolean windows) throws Exception {
            this.windows = windows;
            setRootDirectory(tempDir.toString());
            init();
        }

        @Override
        void forceFile(RandomAccessFile file) throws IOException {
            events.add("force a file of " + file.length());
            if (fileFailure != null) {
                throw fileFailure;
            }
        }

        @Override
        FileChannel openDirectory(Path directory) throws IOException {
            assertEquals(tempDir, directory);
            events.add("open the root");
            if (directoryInterrupts > 0) {
                directoryInterrupts--;
                Thread.currentThread().interrupt();
                throw new ClosedByInterruptException();
            }
            assertFalse(Thread.currentThread().isInterrupted(), "the interrupt would close the channel");
            if (directoryFailure != null) {
                throw directoryFailure;
            }
            return new RecordingChannel(events);
        }
    }

    private Recording recording(boolean windows) throws Exception {
        Recording storage = new Recording(windows);
        events.clear();
        return storage;
    }

    @Test
    void theStorageKnowsTheSystemItRunsOn() {
        assertEquals(System.getProperty("os.name").startsWith("Windows"), new RecordStorage().windows);
    }

    /**
     * A closed file can't be forced, which shows that the system is asked to.
     */
    @Test
    void theFileIsForced() throws Exception {
        RandomAccessFile file = new RandomAccessFile(tempDir.resolve("file").toFile(), "rw");
        new RecordStorage().forceFile(file);
        file.close();

        assertThrows(IOException.class, () -> new RecordStorage().forceFile(file));
    }

    /**
     * A regular file stands for the directory, which can't be opened on Windows.
     */
    @Test
    void theRootIsOpenedForReading() throws Exception {
        Path file = Files.writeString(tempDir.resolve("entries"), "abc");

        try (FileChannel channel = new RecordStorage().openDirectory(file)) {
            ByteBuffer buffer = ByteBuffer.allocate(8);
            assertEquals(3, channel.read(buffer));
            assertEquals("abc", new String(buffer.array(), 0, 3, StandardCharsets.UTF_8));
            assertThrows(NonWritableChannelException.class, () -> channel.write(ByteBuffer.wrap(new byte[1])));
        }
    }

    /**
     * Without the format the records can't be read, so it is on the disk before the first of them.
     */
    @Test
    void theFormatOfANewStorageIsForced() throws Exception {
        new Recording(false);

        long size = Files.size(tempDir.resolve("storage.properties"));
        assertEquals(List.of("force a file of " + size, "open the root", "force true", "close"), events);
        events.clear();

        new Recording(false);
        assertEquals(List.of(), events);
    }

    /**
     * The root holds the names of the data files: it is forced with the first save to each of them.
     */
    @Test
    void aSaveForcesTheRecordAndTheNameOfItsFile() throws Exception {
        RecordStorage storage = recording(false);

        storage.save(1L, bytes("1"));
        assertEquals(List.of("force a file of 64", "open the root", "force true", "close"), events);
        events.clear();

        storage.save(2L, bytes("2"));
        assertEquals(List.of("force a file of 96"), events);
        events.clear();

        storage.save(65536L, bytes("3"));
        assertEquals(List.of("force a file of 32", "open the root", "force true", "close"), events);
    }

    /**
     * A size deleted before its file is replaced must not come back after a power loss.
     */
    @Test
    void aDeleteIsForcedToo() throws Exception {
        RecordStorage storage = recording(true);
        storage.save(1L, bytes("1"));
        events.clear();

        storage.delete(1L);
        assertEquals(List.of("force a file of 64"), events);
        events.clear();

        storage.delete(1L);
        assertEquals(List.of(), events, "nothing to delete");
    }

    @Test
    void onWindowsTheRootIsNotForced() throws Exception {
        RecordStorage storage = recording(true);

        storage.save(1L, bytes("1"));

        assertEquals(List.of("force a file of 64"), events);
    }

    @Test
    void withoutSyncNothingIsForced() throws Exception {
        RecordStorage storage = recording(false);
        storage.setSyncOnSave(false);

        storage.save(1L, bytes("1"));
        storage.delete(1L);
        storage.save(1L, bytes("2"));

        assertEquals(List.of(), events);
        assertEquals("2", text(storage.readAsStream(1L)));
    }

    @Test
    void aRootThatCantBeForcedIsLoggedOnce() throws Exception {
        Recording storage = recording(false);
        storage.directoryFailure = new IOException("no directories here");

        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            storage.save(1L, bytes("1"));
            storage.save(65536L, bytes("2"));
            entries = memory.getEntries(RecordStorage.class);
        }

        assertEquals(List.of("force a file of 64", "open the root", "force a file of 32"), events);
        assertEquals(1, entries.size(), entries.toString());
        LogEntry warning = entries.get(0);
        assertEquals(LogEntry.LogEntryLevel.WARN, warning.getLevel());
        assertSame(storage.directoryFailure, warning.getThrowable());
        assertEquals("Can't write the directory of the storage " + tempDir + " to the disk; a file saved just before "
                + "a power loss may be lost", warning.getFormattedMessage());
        assertEquals("1", text(storage.readAsStream(1L)));
        assertEquals("2", text(storage.readAsStream(65536L)));
    }

    /**
     * The record is changed in place, so a save that fails puts the previous one back.
     */
    @Test
    void aSaveThatCantBeForcedLeavesThePreviousVersion() throws Exception {
        Recording storage = recording(true);
        storage.save(1L, bytes("version 1"));
        storage.fileFailure = new IOException("disk failure");

        StorageException e = assertThrows(StorageException.class, () -> storage.save(1L, bytes("version 2")));
        assertEquals("Can't save file for id '1'", e.getMessage());
        assertSame(storage.fileFailure, e.getCause());
        assertEquals("version 1", text(storage.readAsStream(1L)));

        assertThrows(StorageException.class, () -> storage.save(2L, bytes("new")));
        assertFalse(storage.isExists(2L));

        e = assertThrows(StorageException.class, () -> storage.delete(1L));
        assertEquals("Can't delete file for id '1'", e.getMessage());
        assertEquals(1L, e.getFileId());
        assertSame(storage.fileFailure, e.getCause());
        assertEquals("version 1", text(storage.readAsStream(1L)));
    }

    /**
     * An interrupt would close a FileChannel, and the previous record could not be put back then.
     */
    @Test
    void anInterruptedThreadFinishesItsSave() throws Exception {
        RecordStorage storage = new RecordStorage() {
            @Override
            void forceFile(RandomAccessFile file) throws IOException {
                if (Files.exists(tempDir.resolve("0.rec"))) {
                    Thread.currentThread().interrupt();
                }
                super.forceFile(file);
            }
        };
        storage.setRootDirectory(tempDir.toString());
        storage.init();

        try {
            storage.save(1L, bytes("1"));
        } finally {
            assertTrue(Thread.interrupted(), "the interrupt is left to the caller");
        }

        assertEquals("1", text(storage.readAsStream(1L)));
    }

    @Test
    void anInterruptedThreadForcesTheRootToo() throws Exception {
        Recording storage = recording(false);
        storage.directoryInterrupts = 1;

        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            storage.save(1L, bytes("1"));
            entries = memory.getEntries(RecordStorage.class);
        } finally {
            assertTrue(Thread.interrupted(), "the interrupt is left to the caller");
        }

        assertEquals(List.of("force a file of 64", "open the root", "open the root", "force true", "close"), events);
        assertEquals(List.of(), entries);
        storage.save(65536L, bytes("2"));
        assertFalse(Thread.interrupted());
    }

    @Test
    void aStagedFileIsCommittedAgainAfterAFailure() throws Exception {
        Recording storage = recording(true);
        var staged = storage.stage(1L, bytes("1"));
        storage.fileFailure = new IOException("disk failure");
        assertThrows(StorageException.class, staged::commit);
        assertFalse(storage.isExists(1L));

        storage.fileFailure = null;
        staged.commit();

        assertEquals("1", text(storage.readAsStream(1L)));
    }

    @Test
    void aFailureToPutThePreviousVersionBackIsKeptToo() throws Exception {
        IOException failure = new IOException("disk failure");
        RecordStorage storage = new RecordStorage() {
            @Override
            void forceFile(RandomAccessFile file) throws IOException {
                if (Files.exists(tempDir.resolve("0.rec"))) {
                    file.close();
                    throw failure;
                }
            }
        };
        storage.setRootDirectory(tempDir.toString());
        storage.init();

        StorageException e = assertThrows(StorageException.class, () -> storage.save(1L, bytes("1")));

        assertSame(failure, e.getCause());
        assertEquals(1, failure.getSuppressed().length);
    }
}
