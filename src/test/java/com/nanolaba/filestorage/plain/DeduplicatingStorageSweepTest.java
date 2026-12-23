package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;
import com.nanolaba.filestorage.memory.MemoryStorage;
import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.plain.DeduplicatingStorageTest.LONG_AGO;
import static com.nanolaba.filestorage.plain.DeduplicatingStorageTest.NOW;
import static com.nanolaba.filestorage.plain.DeduplicatingStorageTest.contentFile;
import static com.nanolaba.filestorage.plain.DeduplicatingStorageTest.contents;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * {@link DeduplicatingStorage#rebuild()}: which contents it deletes, and above all which it doesn't.
 */
class DeduplicatingStorageSweepTest {

    private static final Instant A_DAY_AGO = NOW.minus(1, ChronoUnit.DAYS);

    @TempDir
    Path tempDir;

    /**
     * References that do something else when they are listed or saved.
     */
    private static class References extends MemoryStorage {

        interface Step {
            void run() throws Exception;
        }

        private Step onList = () -> { };
        private Step onSave = () -> { };

        private static void run(Step step) throws StorageException {
            try {
                step.run();
            } catch (StorageException | RuntimeException e) {
                throw e;
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        }

        @Override
        public void forEachId(IdAction action) throws StorageException {
            super.forEachId(action);
            Step step = onList;
            onList = () -> { };
            run(step);
        }

        @Override
        public SaveResult save(Long id, InputStream in) throws StorageException {
            Step step = onSave;
            onSave = () -> { };
            run(step);
            return super.save(id, in);
        }
    }

    private final References references = new References();
    private DeduplicatingStorage storage;

    @BeforeEach
    void createStorage() throws Exception {
        storage = opened(references);
        storage.save(1L, bytes("kept"));
        age("kept", LONG_AGO);
    }

    private DeduplicatingStorage opened(IStorage references) throws Exception {
        DeduplicatingStorage opened = new DeduplicatingStorage();
        opened.setRootDirectory(tempDir.toString());
        opened.setReferences(references);
        opened.setSyncOnSave(false);
        opened.clock = Clock.fixed(NOW, ZoneOffset.UTC);
        opened.init();
        return opened;
    }

    private void age(String content, Instant modified) throws IOException {
        Files.setLastModifiedTime(contentFile(tempDir, content), FileTime.from(modified));
    }

    private boolean stored(String content) {
        return Files.exists(contentFile(tempDir, content));
    }

    /**
     * A content that no file refers to, last saved at this time.
     */
    private void garbage(String content, Instant modified) throws Exception {
        storage.save(99L, bytes(content));
        storage.delete(99L);
        age(content, modified);
    }

    @Test
    void aContentWithoutAFileIsDeletedAfterADay() throws Exception {
        garbage("old", A_DAY_AGO.minusMillis(1));
        garbage("a day", A_DAY_AGO);
        garbage("new", NOW);

        storage.rebuild();

        assertFalse(stored("old"));
        assertTrue(stored("a day"));
        assertTrue(stored("new"));
        assertEquals("kept", text(storage.readAsStream(1L)));
    }

    @Test
    void aContentWithOneFileLeftIsKept() throws Exception {
        for (long id = 2; id < 20; id++) {
            storage.save(id, bytes("shared"));
        }
        for (long id = 2; id < 19; id++) {
            storage.delete(id);
        }
        age("shared", LONG_AGO);

        storage.rebuild();
        assertEquals("shared", text(storage.readAsStream(19L)));

        storage.delete(19L);
        storage.rebuild();
        assertFalse(stored("shared"));
    }

    @Test
    void onlyWhatTheStorageMadeIsDeleted() throws Exception {
        garbage("old", LONG_AGO);
        Path contents = tempDir.resolve("contents");
        Path old = contentFile(tempDir, "old");
        List<Path> others = List.of(contents.resolve("notes.txt"), contents.resolve(old.getFileName()),
                old.resolveSibling("copy.dt"), old.resolveSibling(old.getFileName() + ".bak"),
                tempDir.resolve("0.tmp"));
        for (Path other : others) {
            Files.writeString(other, "not ours");
            Files.setLastModifiedTime(other, FileTime.from(LONG_AGO));
        }

        storage.rebuild();

        assertFalse(Files.exists(old));
        for (Path other : others) {
            assertTrue(Files.exists(other), other.toString());
        }
    }

    /**
     * What a process that died left behind; one that is written now has a fresh time.
     */
    @Test
    void anOldTemporaryFileIsDeleted() throws Exception {
        Path old = Files.writeString(tempDir.resolve("contents/a.tmp"), "died");
        Files.setLastModifiedTime(old, FileTime.from(A_DAY_AGO.minusMillis(1)));
        Path recent = Files.writeString(tempDir.resolve("contents/b.tmp"), "writing");
        Files.setLastModifiedTime(recent, FileTime.from(A_DAY_AGO));

        storage.rebuild();

        assertFalse(Files.exists(old));
        assertTrue(Files.exists(recent));
    }

    /**
     * The new file is not among the listed ones, but its save has renewed the time of the content.
     */
    @Test
    void aContentSavedAgainDuringTheSweepIsKept() throws Exception {
        garbage("again", LONG_AGO);
        references.onList = () -> storage.save(2L, bytes("again"));

        storage.rebuild();

        assertEquals("again", text(storage.readAsStream(2L)));
    }

    /**
     * Between the content and the reference of a save the sweep must not look at the content.
     */
    @Test
    void theSweepWaitsForASaveOfTheContent() throws Exception {
        garbage("again", LONG_AGO);
        List<CompletableFuture<Void>> sweep = new ArrayList<>();
        references.onSave = () -> {
            age("again", LONG_AGO);
            sweep.add(CompletableFuture.runAsync(() -> {
                try {
                    storage.rebuild();
                } catch (StorageException e) {
                    throw new AssertionError(e);
                }
            }));
            assertThrows(TimeoutException.class, () -> sweep.get(0).get(300, TimeUnit.MILLISECONDS));
            age("again", NOW);
        };

        storage.save(2L, bytes("again"));
        sweep.get(0).get(10, TimeUnit.SECONDS);

        assertEquals("again", text(storage.readAsStream(2L)));
    }

    @Test
    void aFileDeletedDuringTheSweepIsSkipped() throws Exception {
        garbage("old", LONG_AGO);
        References vanishing = new References() {
            @Override
            public void forEachId(IdAction action) throws StorageException {
                super.forEachId(action);
                action.accept(77L);
            }
        };
        vanishing.save(1L, references.readAsStream(1L));

        opened(vanishing).rebuild();

        assertFalse(stored("old"));
        assertTrue(stored("kept"));
    }

    /**
     * The content it refers to is not known, so any could be the one.
     */
    @Test
    void aReferenceThatCantBeReadStopsTheSweep() throws Exception {
        garbage("old", LONG_AGO);
        references.save(5L, bytes("damaged"));

        StorageException e = assertThrows(StorageException.class, () -> storage.rebuild());

        assertEquals("Can't read the reference of the file 5: no content is deleted, since it could be the one the "
                + "file refers to", e.getMessage());
        assertEquals(5L, e.getFileId());
        assertSame(StorageFileDamagedException.class, e.getCause().getClass());
        assertTrue(stored("old"));
    }

    @Test
    void referencesThatCantBeListedStopTheSweep() throws Exception {
        garbage("old", LONG_AGO);
        StorageException failure = new StorageException("no list", null);
        references.onList = () -> {
            throw failure;
        };

        assertSame(failure, assertThrows(StorageException.class, () -> storage.rebuild()));

        assertTrue(stored("old"));
    }

    /**
     * An empty storage of references looks the same if it was lost, or if a wrong one is set.
     */
    @Test
    void withoutAnyFileNothingIsDeleted() throws Exception {
        storage.delete(1L);
        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            storage.rebuild();
            entries = memory.getEntries(DeduplicatingStorage.class);
        }

        assertTrue(stored("kept"));
        assertEquals(1, entries.size(), entries.toString());
        assertEquals(LogEntry.LogEntryLevel.WARN, entries.get(0).getLevel());
        assertEquals("The storage in " + tempDir + " has 1 contents and no files: nothing is deleted, since it looks the "
                + "same when the references are lost", entries.get(0).getFormattedMessage());

        Files.delete(contentFile(tempDir, "kept"));
        try (MemoryLogger memory = MemoryLogger.capture()) {
            storage.rebuild();
            entries = memory.getEntries(DeduplicatingStorage.class);
        }
        assertEquals(List.of(), entries, "a new storage");
    }

    @Test
    void theSweepLogsWhatItDeleted() throws Exception {
        garbage("12345", LONG_AGO);
        garbage("123", LONG_AGO);
        garbage("spared", NOW);
        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            storage.rebuild();
            storage.rebuild();
            entries = memory.getEntries(DeduplicatingStorage.class);
        }

        assertEquals(List.of("Deleted 2 contents of 8 bytes, which no file refers to, from the storage in " + tempDir),
                entries.stream().map(LogEntry::getFormattedMessage).toList());
        assertEquals(LogEntry.LogEntryLevel.INFO, entries.get(0).getLevel());
    }

    /**
     * One file that can't be deleted must not keep the others in the storage.
     */
    @Test
    void aContentThatCantBeDeletedIsLoggedAndSkipped() throws Exception {
        garbage("12345", LONG_AGO);
        garbage("123", LONG_AGO);
        garbage("1", LONG_AGO);
        IOException failure = new IOException("access denied");
        DeduplicatingStorage failing = new DeduplicatingStorage() {
            @Override
            void deleteFile(Path file) throws IOException {
                if (file.equals(contentFile(tempDir, "123"))) {
                    throw failure;
                }
                super.deleteFile(file);
            }
        };
        failing.setRootDirectory(tempDir.toString());
        failing.setReferences(references);
        failing.clock = Clock.fixed(NOW, ZoneOffset.UTC);
        failing.init();

        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            failing.rebuild();
            entries = memory.getEntries(DeduplicatingStorage.class);
        }

        assertEquals(2, contents(tempDir).size());
        assertTrue(stored("123"));
        assertEquals(2, entries.size(), entries.toString());
        assertEquals(LogEntry.LogEntryLevel.WARN, entries.get(0).getLevel());
        assertSame(failure, entries.get(0).getThrowable());
        assertEquals("Can't delete " + contentFile(tempDir, "123") + ", which no file refers to",
                entries.get(0).getFormattedMessage());
        assertEquals("Deleted 2 contents of 6 bytes, which no file refers to, from the storage in " + tempDir,
                entries.get(1).getFormattedMessage());
    }

    /**
     * A save renames its temporary file at any time, also between the list of them and the look at one.
     */
    @Test
    void aFileThatVanishesDuringTheSweepIsNoFailure() throws Exception {
        garbage("12345", LONG_AGO);
        Path temp = Files.writeString(tempDir.resolve("contents/a.tmp"), "died");
        Files.setLastModifiedTime(temp, FileTime.from(LONG_AGO));
        List<Path> vanished = new ArrayList<>();
        DeduplicatingStorage late = new DeduplicatingStorage() {
            @Override
            void deleteFile(Path file) throws IOException {
                Files.delete(file);
                vanished.add(file);
                super.deleteFile(file);
            }
        };
        late.setRootDirectory(tempDir.toString());
        late.setReferences(references);
        late.clock = Clock.fixed(NOW, ZoneOffset.UTC);
        late.init();

        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            late.rebuild();
            entries = memory.getEntries();
        }

        assertEquals(List.of(temp, contentFile(tempDir, "12345")), vanished);
        assertEquals(List.of(), entries);
    }

    @Test
    void contentsThatCantBeListedFailTheSweep() throws Exception {
        Files.move(tempDir.resolve("contents"), tempDir.resolve("moved"));

        StorageException e = assertThrows(StorageException.class, () -> storage.rebuild());

        assertEquals("Can't list the contents of the storage in " + tempDir, e.getMessage());
        assertNoId(e);
    }

    private static void assertNoId(StorageException e) {
        assertSame(null, e.getFileId());
    }
}
