package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A file staged under a temporary name and committed or discarded, and the counting of the change.
 */
class FileStorageStagingTest {

    @TempDir
    Path tempDir;

    private List<String> files() throws IOException {
        try (Stream<Path> files = Files.walk(tempDir)) {
            return files.filter(Files::isRegularFile)
                    .map(file -> tempDir.relativize(file).toString())
                    .filter(name -> !name.equals(StorageLayout.FILENAME))
                    .sorted()
                    .collect(Collectors.toList());
        }
    }

    @Test
    void aCommittedFileIsCommittedOnlyOnce() throws Exception {
        FileStorage storage = FileStorageTest.fileStorage(tempDir);
        StagedSave staged = storage.stage(1L, bytes("1"));
        staged.commit();

        IllegalStateException e = assertThrows(IllegalStateException.class, staged::commit);

        assertEquals("The file for id '1' is committed already", e.getMessage());
        staged.discard();
        assertEquals("1", text(storage.readAsStream(1L)), "a discard after the commit does nothing");
    }

    @Test
    void aDiscardedFileIsNotCommitted() throws Exception {
        FileStorage storage = FileStorageTest.fileStorage(tempDir);
        StagedSave staged = storage.stage(1L, bytes("1"));
        staged.discard();
        staged.discard();

        IllegalStateException e = assertThrows(IllegalStateException.class, staged::commit);

        assertEquals("The file for id '1' is discarded already", e.getMessage());
        assertEquals(List.of(), files());
    }

    /**
     * The input is closed before the file is staged: if it fails, the staged file is thrown away.
     */
    @Test
    void anInputThatCantBeClosedLeavesNoFile() throws Exception {
        FileStorage storage = FileStorageTest.fileStorage(tempDir);
        IOException failure = new IOException("close failed");
        InputStream unclosable = new ByteArrayInputStream("1".getBytes()) {
            @Override
            public void close() throws IOException {
                throw failure;
            }
        };

        StorageException e = assertThrows(StorageException.class, () -> storage.stage(1L, unclosable));

        assertSame(failure, e.getCause());
        assertEquals(List.of(), files());
    }

    @Test
    void aWriteWithoutAnIdIsRefused() throws Exception {
        FileStorage storage = FileStorageTest.fileStorage(tempDir);

        assertThrows(NullPointerException.class, () -> storage.write(null, out -> out.write(1)));
        assertThrows(NullPointerException.class, () -> storage.stage(null, bytes("1")));
        assertThrows(NullPointerException.class, () -> storage.delete(null));
        assertEquals(List.of(), files());
    }

    @Test
    void aCountedChangeIsMade() {
        FileStorage storage = new FileStorage();
        boolean[] made = new boolean[1];

        storage.count(1L, () -> made[0] = true);

        assertTrue(made[0]);
    }

    /**
     * The file is changed by then, so a failure to count the change is logged, not thrown: a warning for the first
     * failure of a series, then debug lines until a change is counted again.
     */
    @Test
    void aFailureToCountIsLoggedOnceForASeries() {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(tempDir.toString());
        RuntimeException first = new IllegalStateException("first");
        RuntimeException second = new IllegalStateException("second");
        RuntimeException third = new IllegalStateException("third");

        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            storage.count(1L, () -> {
                throw first;
            });
            storage.count(2L, () -> {
                throw second;
            });
            storage.count(3L, () -> {
            });
            storage.count(4L, () -> {
                throw third;
            });
            entries = memory.getEntries(FileStorage.class);
        }

        assertEquals(List.of(LogEntry.LogEntryLevel.WARN, LogEntry.LogEntryLevel.DEBUG, LogEntry.LogEntryLevel.WARN),
                entries.stream().map(LogEntry::getLevel).collect(Collectors.toList()), entries.toString());
        assertEquals("Can't count the change of file for id '1' in the statistics of the storage " + tempDir
                + "; the file is changed, and the next walk corrects the totals", entries.get(0).getFormattedMessage());
        assertEquals("Still can't count the changes in the statistics of the storage " + tempDir,
                entries.get(1).getFormattedMessage());
        assertTrue(entries.get(2).getFormattedMessage().startsWith("Can't count the change of file for id '4'"));
        assertSame(first, entries.get(0).getThrowable());
        assertSame(second, entries.get(1).getThrowable());
        assertSame(third, entries.get(2).getThrowable());
    }
}
