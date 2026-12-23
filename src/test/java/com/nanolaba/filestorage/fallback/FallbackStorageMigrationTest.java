package com.nanolaba.filestorage.fallback;

import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.TestStreams;
import com.nanolaba.filestorage.memory.MemoryStorage;
import com.nanolaba.filestorage.util.FileByFile;
import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.fallback.FallbackMemoryStorageTest.fallback;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link FallbackStorage#migrate()}: an original is deleted only when its copy is known to be good.
 */
class FallbackStorageMigrationTest {

    private final MemoryStorage previous = new MemoryStorage();

    private void fill(int files) throws Exception {
        for (long id = 1; id <= files; id++) {
            previous.save(id, bytes("file " + id));
        }
    }

    private long left() throws Exception {
        return previous.getStorageInfo().getFileCount();
    }

    @Test
    void everyFileMovesOnce() throws Exception {
        MemoryStorage primary = new MemoryStorage();
        FallbackStorage storage = fallback(primary, previous);
        fill(5);
        primary.save(6L, bytes("already there"));

        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            assertEquals(5L, storage.migrate());
            entries = memory.getEntries(FileByFile.class);
        }

        assertEquals(0L, left());
        assertEquals(6L, primary.getStorageInfo().getFileCount());
        assertEquals("file 3", text(primary.readAsStream(3L)));
        assertEquals(1, entries.size(), entries.toString());
        assertEquals(LogEntry.LogEntryLevel.INFO, entries.get(0).getLevel());
        assertEquals("The migration is complete: 5 files moved", entries.get(0).getFormattedMessage());
        assertEquals(0L, storage.migrate());
    }

    /**
     * Left by a process that died between the steps of a save: the file in the new storage is the newer one.
     */
    @Test
    void anOldVersionLeftBehindIsDeleted() throws Exception {
        MemoryStorage primary = new MemoryStorage();
        previous.save(1L, bytes("old"));
        primary.save(1L, bytes("new"));

        assertEquals(0L, fallback(primary, previous).migrate(), "nothing had to be moved");

        assertEquals("new", text(primary.readAsStream(1L)));
        assertEquals(0L, left());
    }

    /**
     * It may be a copy whose check a crash cut off, and the original is the only other one.
     */
    @Test
    void anOldVersionStaysWhileTheNewOneCantBeRead() throws Exception {
        MemoryStorage primary = new MemoryStorage() {
            @Override
            public InputStream readAsStream(Long id) {
                return new TestStreams.BrokenInputStream(2);
            }
        };
        previous.save(1L, bytes("old"));
        primary.save(1L, bytes("new"));

        StorageException e = assertThrows(StorageException.class, () -> fallback(primary, previous).migrate());

        assertEquals("Can't read file for id '1'", e.getCause().getMessage());
        assertEquals("connection reset", e.getCause().getCause().getMessage());
        assertEquals("old", text(previous.readAsStream(1L)));
        assertTrue(primary.isExists(1L), "it may be a newer version, not a copy");
    }

    /**
     * A storage that spoils what it saves, or fails to read it.
     */
    private static MemoryStorage spoiling(long spoiled, IOException readFailure) {
        return new MemoryStorage() {
            @Override
            public InputStream readAsStream(Long id) throws StorageException {
                if (id != spoiled || !isExists(id)) {
                    return super.readAsStream(id);
                }
                if (readFailure != null) {
                    throw new StorageException("bad sector", readFailure, id);
                }
                return bytes("file 2 with noise");
            }
        };
    }

    @Test
    void anOriginalStaysIfItsCopyDiffers() throws Exception {
        MemoryStorage primary = spoiling(2, null);
        FallbackStorage storage = fallback(primary, previous);
        fill(3);

        List<LogEntry> entries;
        StorageException e;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            e = assertThrows(StorageException.class, storage::migrate);
            entries = memory.getEntries(FileByFile.class);
        }

        assertEquals("The migration is not complete: 2 files moved, 1 failed and stay as they are, see the log",
                e.getMessage());
        assertEquals(2L, e.getFileId());
        assertEquals("The copy of file for id '2' differs from the original", e.getCause().getMessage());
        assertFalse(primary.isExists(2L), "a bad copy would hide the original");
        assertEquals("file 2", text(storage.readAsStream(2L)));
        assertEquals(1L, left());
        assertEquals(1, entries.size(), entries.toString());
        assertEquals(LogEntry.LogEntryLevel.WARN, entries.get(0).getLevel());
        assertSame(e.getCause(), entries.get(0).getThrowable());
        assertEquals("The migration failed for the file 2, which stays as it is", entries.get(0).getFormattedMessage());
    }

    @Test
    void anOriginalStaysIfItsCopyCantBeRead() throws Exception {
        MemoryStorage primary = spoiling(1, new IOException("disk failure"));
        fill(1);

        StorageException e = assertThrows(StorageException.class, () -> fallback(primary, previous).migrate());

        assertEquals("bad sector", e.getCause().getMessage());
        assertFalse(primary.isExists(1L));
        assertEquals("file 1", text(previous.readAsStream(1L)));
    }

    @Test
    void aBadCopyThatCantBeDeletedIsReported() throws Exception {
        StorageException deleteFailure = new StorageException("read-only now", 1L);
        MemoryStorage primary = new MemoryStorage() {
            @Override
            public InputStream readAsStream(Long id) {
                return bytes("noise");
            }

            @Override
            public void delete(Long id) throws StorageException {
                throw deleteFailure;
            }
        };
        fill(1);

        StorageException e = assertThrows(StorageException.class, () -> fallback(primary, previous).migrate());

        assertSame(deleteFailure, e.getCause().getSuppressed()[0]);
        assertEquals(1L, left());
    }

    /**
     * One damaged file must not keep the others from moving, however often the migration is run.
     */
    @Test
    void aFileThatCantBeReadStaysAndTheOthersMove() throws Exception {
        MemoryStorage primary = new MemoryStorage();
        MemoryStorage previous = new MemoryStorage() {
            @Override
            public InputStream readAsStream(Long id) throws StorageException {
                return id == 2 || id == 4 ? new TestStreams.BrokenInputStream(3) : super.readAsStream(id);
            }
        };
        for (long id = 1; id <= 5; id++) {
            previous.save(id, bytes("file " + id));
        }

        StorageException e = assertThrows(StorageException.class, () -> fallback(primary, previous).migrate());

        assertEquals("The migration is not complete: 3 files moved, 2 failed and stay as they are, see the log",
                e.getMessage());
        assertEquals(2L, e.getFileId(), "the first one");
        assertEquals(3L, primary.getStorageInfo().getFileCount());
        assertFalse(primary.isExists(2L));
        assertTrue(previous.isExists(2L));
        assertTrue(previous.isExists(4L));
    }

    @Test
    void aStorageThatKeepsFailingEndsTheMigration() throws Exception {
        List<Long> tried = new ArrayList<>();
        MemoryStorage primary = new MemoryStorage() {
            @Override
            public SaveResult save(Long id, InputStream in) throws StorageException {
                tried.add(id);
                if (tried.size() != 51) {
                    throw new StorageException("disk full", id);
                }
                return super.save(id, in);
            }
        };
        fill(300);

        StorageException e = assertThrows(StorageException.class, () -> fallback(primary, previous).migrate());

        assertEquals(151, tried.size(), "a file that moves starts the count again");
        assertEquals("The migration has stopped after 100 failures in a row, 1 files moved: run it again when the "
                + "storage works", e.getMessage());
        assertEquals("disk full", e.getCause().getMessage());
        assertEquals(tried.get(150), e.getFileId());
        assertEquals(299L, left());
    }

    @Test
    void aFileDeletedSinceItWasListedIsNoFailure() throws Exception {
        MemoryStorage previous = new MemoryStorage() {
            @Override
            public void forEachId(IdAction action) throws StorageException {
                action.accept(7L);
                super.forEachId(action);
            }
        };
        previous.save(1L, bytes("file"));

        assertEquals(1L, fallback(new MemoryStorage(), previous).migrate());
    }

    @Test
    void anInterruptEndsTheMigrationBetweenFiles() throws Exception {
        MemoryStorage primary = new MemoryStorage() {
            @Override
            public SaveResult save(Long id, InputStream in) throws StorageException {
                SaveResult result = super.save(id, in);
                if (getStorageInfo().getFileCount() == 2) {
                    Thread.currentThread().interrupt();
                }
                return result;
            }
        };
        FallbackStorage storage = fallback(primary, previous);
        fill(5);

        StorageException e = assertThrows(StorageException.class, storage::migrate);

        assertTrue(Thread.interrupted(), "the interrupt is left to the caller");
        assertEquals("The migration was interrupted, 2 files moved: run it again for the rest", e.getMessage());
        assertNull(e.getCause());
        assertEquals(3L, left());
        assertEquals(3L, storage.migrate());
    }

    /**
     * The interrupt closes the channel of a file being copied; that file is not damaged.
     */
    @Test
    void aCopyCutOffByAnInterruptIsNoFailedFile() throws Exception {
        StorageException cutOff = new StorageException("channel closed", 1L);
        MemoryStorage primary = new MemoryStorage() {
            @Override
            public SaveResult save(Long id, InputStream in) throws StorageException {
                Thread.currentThread().interrupt();
                throw cutOff;
            }
        };
        fill(1);

        List<LogEntry> entries;
        StorageException e;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            e = assertThrows(StorageException.class, () -> fallback(primary, previous).migrate());
            entries = memory.getEntries(FileByFile.class);
        }

        assertTrue(Thread.interrupted());
        assertEquals("The migration was interrupted, 0 files moved: run it again for the rest", e.getMessage());
        assertSame(cutOff, e.getCause());
        assertEquals(List.of(), entries);
        assertEquals(1L, left());
    }

    /**
     * A save, a write, a commit or a delete of the file being moved waits, or the old version could overwrite the
     * new one, and a deleted file could come back.
     */
    @Test
    void aChangeOfTheFileBeingMovedWaits() throws Exception {
        for (String change : new String[]{"save", "write", "commit", "delete"}) {
            FallbackStorage[] opened = new FallbackStorage[1];
            List<CompletableFuture<Void>> changes = new ArrayList<>();
            MemoryStorage primary = new MemoryStorage() {
                @Override
                public SaveResult save(Long id, InputStream in) throws StorageException {
                    if (changes.isEmpty()) {
                        changes.add(CompletableFuture.runAsync(() -> change(opened[0], change)));
                        assertThrows(TimeoutException.class, () -> changes.get(0).get(200, TimeUnit.MILLISECONDS),
                                change + " doesn't wait");
                    }
                    return super.save(id, in);
                }
            };
            MemoryStorage previous = new MemoryStorage();
            previous.save(1L, bytes("old"));
            opened[0] = fallback(primary, previous);

            opened[0].migrate();
            changes.get(0).get(10, TimeUnit.SECONDS);

            assertFalse(previous.isExists(1L), change);
            assertEquals(!change.equals("delete"), opened[0].isExists(1L), change);
            if (opened[0].isExists(1L)) {
                assertEquals("new", text(opened[0].readAsStream(1L)), change);
            }
        }
    }

    private static void change(FallbackStorage storage, String change) {
        try {
            switch (change) {
                case "save" -> storage.save(1L, bytes("new"));
                case "write" -> storage.write(1L, out -> out.write(new byte[]{'n', 'e', 'w'}));
                case "commit" -> storage.stage(1L, bytes("new")).commit();
                default -> storage.delete(1L);
            }
        } catch (StorageException e) {
            throw new AssertionError(e);
        }
    }
}
