package com.nanolaba.filestorage.fallback;

import com.nanolaba.filestorage.FileTail;
import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.TestStreams;
import com.nanolaba.filestorage.memory.MemoryStorage;
import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.fallback.FallbackMemoryStorageTest.fallback;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Which of the two storages a {@link FallbackStorage} reads and changes, and what is left when a step fails.
 */
class FallbackStorageTest {

    private final MemoryStorage primary = new MemoryStorage();
    private final MemoryStorage previous = new MemoryStorage();
    private FallbackStorage storage;

    @BeforeEach
    void createStorage() throws Exception {
        storage = fallback(primary, previous);
    }

    /**
     * A storage whose deletes fail.
     */
    private static MemoryStorage withoutDeletes(Exception failure) {
        return new MemoryStorage() {
            @Override
            public void delete(Long id) throws StorageException {
                if (failure instanceof StorageException) {
                    throw (StorageException) failure;
                }
                throw (RuntimeException) failure;
            }
        };
    }

    @Test
    void aFileNotMovedYetIsRead() throws Exception {
        previous.save(1L, bytes("old"));

        assertEquals("old", text(storage.readAsStream(1L)));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        storage.read(1L, out);
        assertEquals("old", out.toString());
        assertEquals(3L, storage.size(1L));
        assertTrue(storage.isExists(1L));
        assertArrayEquals(new byte[]{'l', 'd'}, storage.readTail(1L, 2).bytes());
        assertTrue(previous.isExists(1L), "reading moves nothing");
    }

    /**
     * After a crash between the steps of a save the id is in both storages.
     */
    @Test
    void theNewStorageWins() throws Exception {
        previous.save(1L, bytes("old"));
        primary.save(1L, bytes("newer"));
        previous.save(2L, bytes("old"));
        primary.save(2L, bytes(""));

        assertEquals("newer", text(storage.readAsStream(1L)));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        storage.read(1L, out);
        assertEquals("newer", out.toString());
        assertEquals(5L, storage.size(1L));
        assertEquals(5L, storage.readTail(1L, 0).fileSize());
        assertEquals(0L, storage.size(2L), "an empty file is not a missing one");
        assertEquals("", text(storage.readAsStream(2L)));
    }

    @Test
    void aSavedFileLeavesThePreviousStorage() throws Exception {
        for (long id = 1; id <= 3; id++) {
            previous.save(id, bytes("old"));
        }

        assertEquals(3L, storage.save(1L, bytes("new")).getBytesSaved());
        assertEquals(3L, storage.write(2L, out -> out.write(new byte[]{'n', 'e', 'w'})).getBytesSaved());
        StagedSave staged = storage.stage(3L, bytes("new"));
        assertEquals(3L, staged.getResult().getBytesSaved());
        assertEquals("old", text(storage.readAsStream(3L)));
        assertTrue(previous.isExists(3L));
        staged.commit();

        for (long id = 1; id <= 3; id++) {
            assertEquals("new", text(primary.readAsStream(id)));
            assertFalse(previous.isExists(id));
        }
    }

    @Test
    void aFailedSaveLeavesTheFileNotMovedYet() throws Exception {
        previous.save(1L, bytes("old"));

        assertThrows(StorageException.class, () -> storage.save(1L, new TestStreams.BrokenInputStream(5)));
        assertThrows(StorageException.class, () -> storage.write(1L, out -> {
            throw new IOException("no content");
        }));
        assertThrows(StorageException.class, () -> storage.stage(1L, new TestStreams.BrokenInputStream(5)));
        storage.stage(1L, bytes("discarded")).discard();

        assertEquals("old", text(previous.readAsStream(1L)));
        assertFalse(primary.isExists(1L));
    }

    @Test
    void aSaveWithoutAnIdClosesTheInput() {
        AtomicBoolean closed = new AtomicBoolean();
        InputStream in = new ByteArrayInputStream(new byte[1]) {
            @Override
            public void close() throws IOException {
                closed.set(true);
                throw new IOException("must not hide the reason");
            }
        };

        NullPointerException e = assertThrows(NullPointerException.class, () -> storage.save(null, in));

        assertEquals("id", e.getMessage());
        assertEquals("must not hide the reason", e.getSuppressed()[0].getMessage());
        assertTrue(closed.get());
        assertThrows(NullPointerException.class, () -> storage.save(null, null));
        assertThrows(NullPointerException.class, () -> storage.write(null, out -> { }));
        assertThrows(NullPointerException.class, () -> storage.stage(null, bytes("1")));
        assertThrows(NullPointerException.class, () -> storage.delete(null));
        assertThrows(NullPointerException.class, () -> storage.size(null));
    }

    @Test
    void theInputIsClosedOnce() throws Exception {
        List<String> closed = new ArrayList<>();
        class Input extends ByteArrayInputStream {
            private Input() {
                super(new byte[]{'1'});
            }

            @Override
            public void close() throws IOException {
                closed.add("close");
                if (closed.size() > 1) {
                    throw new IOException("closed already");
                }
            }
        }

        storage.save(1L, new Input());
        assertEquals(List.of("close"), closed);
        closed.clear();
        storage.stage(1L, new Input()).commit();
        assertEquals(List.of("close"), closed);

        closed.clear();
        assertThrows(IllegalStateException.class, () -> new FallbackStorage().save(1L, new Input()));
        assertEquals(List.of("close"), closed);
        closed.clear();
        assertThrows(IllegalStateException.class, () -> new FallbackStorage().stage(1L, new Input()));
        assertEquals(List.of("close"), closed);
    }

    /**
     * The new version is saved and hides the old one, so the save has not failed.
     */
    @Test
    void aReplacedFileThatCantBeDeletedIsLogged() throws Exception {
        for (Exception failure : new Exception[]{new StorageException("read-only volume", 1L),
                new UnsupportedOperationException("read-only storage")}) {
            MemoryStorage previous = withoutDeletes(failure);
            previous.save(1L, bytes("old"));
            FallbackStorage storage = fallback(new MemoryStorage(), previous);

            List<LogEntry> entries;
            try (MemoryLogger memory = MemoryLogger.capture()) {
                storage.save(1L, bytes("new"));
                entries = memory.getEntries(FallbackStorage.class);
            }

            assertEquals("new", text(storage.readAsStream(1L)));
            assertEquals(1, entries.size(), entries.toString());
            assertEquals(LogEntry.LogEntryLevel.WARN, entries.get(0).getLevel());
            assertSame(failure, entries.get(0).getThrowable());
            assertEquals("The replaced version of the file 1 stays in the previous storage: it can't be deleted; "
                    + "the new version hides it", entries.get(0).getFormattedMessage());
        }
    }

    @Test
    void aDeletedFileIsInNeitherStorage() throws Exception {
        primary.save(1L, bytes("new"));
        previous.save(1L, bytes("old"));
        previous.save(2L, bytes("old"));
        primary.save(3L, bytes("new"));

        for (long id = 1; id <= 4; id++) {
            storage.delete(id);
            assertFalse(storage.isExists(id));
            assertFalse(primary.isExists(id));
            assertFalse(previous.isExists(id));
        }
    }

    /**
     * The other way round a delete that stops half way would bring the old version back.
     */
    @Test
    void aDeleteStartsWithThePreviousStorage() throws Exception {
        StorageException failure = new StorageException("disk failure", 1L);
        MemoryStorage primary = withoutDeletes(failure);
        primary.save(1L, bytes("new"));
        previous.save(1L, bytes("old"));
        FallbackStorage storage = fallback(primary, previous);

        assertSame(failure, assertThrows(StorageException.class, () -> storage.delete(1L)));

        assertFalse(previous.isExists(1L));
        assertEquals("new", text(storage.readAsStream(1L)));
    }

    @Test
    void aDeleteThatFailsInThePreviousStorageChangesNothing() throws Exception {
        StorageException failure = new StorageException("disk failure", 1L);
        MemoryStorage previous = withoutDeletes(failure);
        previous.save(1L, bytes("old"));
        primary.save(1L, bytes("new"));
        FallbackStorage storage = fallback(primary, previous);

        assertSame(failure, assertThrows(StorageException.class, () -> storage.delete(1L)));

        assertEquals("new", text(storage.readAsStream(1L)));
    }

    /**
     * Another thread moves the file after the reader has missed it in the new storage and before it looks into the
     * previous one.
     */
    @Test
    void aFileMovedWhileItIsLookedForIsFound() throws Throwable {
        FallbackStorage[] opened = new FallbackStorage[1];
        MemoryStorage previous = new MemoryStorage() {
            private boolean moving;

            private void move() throws StorageException {
                if (!moving) {
                    moving = true;
                    opened[0].migrate();
                    moving = false;
                }
            }

            @Override
            public void read(Long id, OutputStream out) throws StorageException {
                move();
                super.read(id, out);
            }

            @Override
            public InputStream readAsStream(Long id) throws StorageException {
                move();
                return super.readAsStream(id);
            }

            @Override
            public FileTail readTail(Long id, int maxBytes) throws StorageException {
                move();
                return super.readTail(id, maxBytes);
            }

            @Override
            public long size(Long id) throws StorageException {
                move();
                return super.size(id);
            }

            @Override
            public boolean isExists(Long id) throws StorageException {
                move();
                return super.isExists(id);
            }
        };
        FallbackStorage storage = fallback(primary, previous);
        opened[0] = storage;
        ByteArrayOutputStream out = new ByteArrayOutputStream();

        for (Executable look : List.<Executable>of(
                () -> assertEquals("file", text(storage.readAsStream(1L))),
                () -> {
                    storage.read(1L, out);
                    assertEquals("file", out.toString());
                },
                () -> assertEquals(4L, storage.readTail(1L, 1).fileSize()),
                () -> assertEquals(4L, storage.size(1L)),
                () -> assertTrue(storage.isExists(1L)))) {
            primary.delete(1L);
            previous.save(1L, bytes("file"));
            look.execute();
            assertTrue(primary.isExists(1L), "moved meanwhile");
        }
    }

    @Test
    void otherFailuresOfTheNewStorageAreNotHidden() throws Exception {
        StorageException failure = new StorageException("disk failure", 1L);
        MemoryStorage primary = new MemoryStorage() {
            @Override
            public InputStream readAsStream(Long id) throws StorageException {
                throw failure;
            }
        };
        previous.save(1L, bytes("old"));
        FallbackStorage storage = fallback(primary, previous);

        assertSame(failure, assertThrows(StorageException.class, () -> storage.readAsStream(1L)));
    }

    @Test
    void aMissingFileIsNamed() {
        assertEquals(7L, assertThrows(StorageFileNotFoundException.class, () -> storage.readAsStream(7L)).getFileId());
    }

    private static List<Long> ids(IStorage storage) throws StorageException {
        List<Long> ids = new ArrayList<>();
        storage.forEachId(ids::add);
        ids.sort(null);
        return ids;
    }

    @Test
    void everyIdIsVisitedOnce() throws Exception {
        for (long id : new long[]{5, -3, 1, 4}) {
            previous.save(id, bytes("old"));
        }
        for (long id : new long[]{2, 4, 6, -3, 0}) {
            primary.save(id, bytes("new"));
        }

        assertEquals(List.of(-3L, 0L, 1L, 2L, 4L, 5L, 6L), ids(storage));
    }

    /**
     * A file that moves during the walk was there all the time.
     */
    @Test
    void aFileMovedDuringTheWalkIsVisitedOnce() throws Exception {
        for (long id = 1; id <= 5; id++) {
            previous.save(id, bytes("file"));
        }
        List<Long> visited = new ArrayList<>();

        storage.forEachId(id -> {
            storage.migrate();
            visited.add(id);
        });

        visited.sort(null);
        assertEquals(List.of(1L, 2L, 3L, 4L, 5L), visited);
    }

    @Test
    void theWalkMayDelete() throws Exception {
        previous.save(1L, bytes("old"));
        primary.save(2L, bytes("new"));

        storage.forEachId(storage::delete);

        assertEquals(List.of(), ids(storage));
    }

    @Test
    void bothStoragesAreRecounted() throws Exception {
        List<String> rebuilt = new ArrayList<>();
        class Counted extends MemoryStorage {
            private final String name;

            Counted(String name) {
                this.name = name;
            }

            @Override
            public void rebuild() {
                rebuilt.add(name);
            }
        }

        fallback(new Counted("primary"), new Counted("previous")).rebuild();

        assertEquals(List.of("primary", "previous"), rebuilt);
    }
}
