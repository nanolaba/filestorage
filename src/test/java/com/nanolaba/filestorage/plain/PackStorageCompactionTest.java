package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;
import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.plain.PackRoots.contents;
import static com.nanolaba.filestorage.plain.PackRoots.damage;
import static com.nanolaba.filestorage.plain.PackRoots.killed;
import static com.nanolaba.filestorage.plain.PackRoots.names;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What {@link PackStorage#rebuild()} deletes and what it keeps. A file here takes 64 bytes and a segment is full with
 * four of them.
 */
class PackStorageCompactionTest {

    @TempDir
    Path tempDir;

    private Path root;
    private PackStorage storage;
    private final Hooks disk = new Hooks();

    /**
     * What happens at the moments a test is about.
     */
    private static final class Hooks extends PackDisk {

        interface Hook {
            void run() throws Exception;
        }

        Hook onForce;
        Hook onOpen;
        IOException deleteFailure;

        private static void run(Hook hook) throws IOException {
            if (hook != null) {
                try {
                    hook.run();
                } catch (IOException | RuntimeException e) {
                    throw e;
                } catch (Exception e) {
                    throw new AssertionError(e);
                }
            }
        }

        @Override
        void force(RandomAccessFile file) throws IOException {
            Hook hook = onForce;
            onForce = null;
            run(hook);
            super.force(file);
        }

        @Override
        FileChannel open(Path file) throws IOException {
            Hook hook = onOpen;
            onOpen = null;
            run(hook);
            return super.open(file);
        }

        @Override
        void delete(Path file) throws IOException {
            if (deleteFailure != null) {
                throw deleteFailure;
            }
            super.delete(file);
        }
    }

    @BeforeEach
    void open() throws Exception {
        root = tempDir.resolve("pack");
        reopen();
    }

    private void reopen() throws StorageException {
        storage = PackRoots.storage(root);
        storage.setSegmentSize(24 + 4 * 64);
        storage.disk = disk;
        storage.init();
    }

    @AfterEach
    void close() {
        storage.close();
    }

    private static String content(long id) {
        return String.format("contents of file %3d", id);
    }

    private void save(long... ids) throws StorageException {
        for (long id : ids) {
            storage.save(id, bytes(content(id)));
        }
    }

    private Set<String> segments() throws IOException {
        TreeSet<String> names = names(root);
        names.removeIf(name -> !name.endsWith(".pack"));
        return names;
    }

    /**
     * The files are there in the storage, after a kill and after a restart.
     */
    private void assertFiles(Map<Long, String> expected) throws Exception {
        assertEquals(expected, contents(storage));
        assertEquals(expected, contents(killed(root)));
        storage.close();
        reopen();
        assertEquals(expected, contents(storage));
    }

    @Test
    void aSegmentOfMostlyOldFilesIsCompacted() throws Exception {
        save(1, 2, 3, 4);
        save(1, 2, 3);

        try (MemoryLogger log = MemoryLogger.capture()) {
            storage.rebuild();
            LogEntry entry = log.getEntries().get(0);
            assertEquals("Compacted 1 segments of the storage in " + root, entry.getFormattedMessage());
            assertEquals(LogEntry.LogEntryLevel.INFO, entry.getLevel());
        }

        assertEquals(Set.of("000002.pack"), segments());
        assertFalse(names(root).contains("000001.idx"));
        assertEquals(24 + 4 * 64, Files.size(root.resolve("000002.pack")));
        assertFiles(Map.of(1L, content(1), 2L, content(2), 3L, content(3), 4L, content(4)));
    }

    @Test
    void aSegmentThatIsHalfInUseStays() throws Exception {
        save(1, 2, 3, 4);
        save(1, 2);

        try (MemoryLogger log = MemoryLogger.capture()) {
            storage.rebuild();
            assertEquals(List.of(), log.getEntries());
        }

        assertEquals(Set.of("000001.pack", "000002.pack"), segments());
    }

    /**
     * Or a small storage would never give the space back.
     */
    @Test
    void theLastSegmentIsCompactedToo() throws Exception {
        save(1, 1, 1);

        storage.rebuild();

        assertEquals(Set.of("000002.pack"), segments());
        assertEquals(24 + 64, Files.size(root.resolve("000002.pack")));
        assertFiles(Map.of(1L, content(1)));

        storage.rebuild();
        assertEquals(Set.of("000002.pack"), segments(), "nothing to do");
        storage.delete(1L);
        storage.rebuild();
        assertEquals(24, Files.size(root.resolve("000003.pack")));
        storage.rebuild();
        assertEquals(Set.of("000003.pack"), segments(), "an empty segment is no garbage");
    }

    /**
     * The mark says that the file is gone as long as an old version of it is on the disk.
     */
    @Test
    void aDeletedFileDoesNotComeBack() throws Exception {
        save(1, 2, 3, 4);
        save(5, 6, 7);
        storage.delete(1L);
        storage.delete(1L);
        for (long id : new long[]{5, 6, 7}) {
            storage.delete(id);
        }
        assertEquals(Set.of("000001.pack", "000002.pack", "000003.pack"), segments());

        storage.rebuild();

        assertEquals(Set.of("000001.pack", "000004.pack"), segments());
        assertEquals(24 + 40, Files.size(root.resolve("000004.pack")), "only the mark of file 1 is needed");
        assertFiles(Map.of(2L, content(2), 3L, content(3), 4L, content(4)));

        storage.delete(2L);
        storage.delete(3L);
        storage.rebuild();
        assertFiles(Map.of(4L, content(4)));
        storage.rebuild();
        assertEquals(1, segments().size());
        assertFiles(Map.of(4L, content(4)));
    }

    @Test
    void aFileSavedAgainNeedsNoMark() throws Exception {
        save(1, 2, 3, 4);
        storage.delete(1L);
        storage.save(1L, bytes("1"));
        save(5, 5, 5);
        assertEquals(Set.of("000001.pack", "000002.pack"), segments());
        storage.rebuild();

        // file 1 of 48 bytes and file 5
        assertEquals(24 + 48 + 64, Files.size(root.resolve("000003.pack")));
        assertFiles(Map.of(1L, "1", 2L, content(2), 3L, content(3), 4L, content(4), 5L, content(5)));
    }

    /**
     * The content is in the first segment, the commit in the second one.
     */
    @Test
    void aCommittedFileStaysCommitted() throws Exception {
        save(1, 2, 3);
        StagedSave staged = storage.stage(1L, bytes(content(10)));
        save(5, 5);
        StagedSave replaced = storage.stage(6L, bytes("6"));
        staged.commit();
        replaced.commit();
        save(6, 5);
        assertEquals(Set.of("000001.pack", "000002.pack", "000003.pack"), segments());
        assertEquals(24 + 2 * 64, Files.size(root.resolve("000003.pack")));

        storage.rebuild();

        assertEquals(Set.of("000001.pack", "000003.pack"), segments());
        assertEquals(24 + 64 + 64 + 40, Files.size(root.resolve("000003.pack")), "file 6 and the commit of file 1");
        assertFiles(Map.of(1L, content(10), 2L, content(2), 3L, content(3), 5L, content(5), 6L, content(6)));

        // Now the content moves, and its commit is worth nothing.
        storage.delete(2L);
        storage.delete(3L);
        storage.rebuild();
        assertFiles(Map.of(1L, content(10), 5L, content(5), 6L, content(6)));
    }

    /**
     * An old version, its successor staged and committed, all in different segments.
     */
    @Test
    void aCommitToADeletedSegmentIsIgnored() throws Exception {
        save(1, 2, 3, 4);
        StagedSave staged = storage.stage(1L, bytes(content(10)));
        save(5, 5, 5);
        staged.commit();
        save(6, 7, 8);
        storage.save(1L, bytes("1"));
        storage.delete(5L);
        assertEquals(Set.of("000001.pack", "000002.pack", "000003.pack", "000004.pack"), segments());

        storage.rebuild();

        assertFalse(segments().contains("000002.pack"));
        assertTrue(segments().contains("000003.pack"), "with the commit");
        assertFiles(Map.of(1L, "1", 2L, content(2), 3L, content(3), 4L, content(4), 6L, content(6), 7L, content(7),
                8L, content(8)));
    }

    @Test
    void aStagedFileKeepsItsSegment() throws Exception {
        StagedSave committed = storage.stage(1L, bytes(content(1)));
        StagedSave discarded = storage.stage(2L, bytes(content(2)));
        save(3, 3, 3);
        assertEquals(Set.of("000001.pack", "000002.pack"), segments());

        storage.rebuild();
        assertEquals(Set.of("000001.pack", "000002.pack"), segments());
        discarded.discard();
        storage.rebuild();
        assertEquals(Set.of("000001.pack", "000002.pack"), segments());
        committed.commit();
        storage.rebuild();

        assertEquals(Set.of("000002.pack"), segments());
        assertFiles(Map.of(1L, content(1), 3L, content(3)));
    }

    @Test
    void aStagedFileKeepsNoOtherSegment() throws Exception {
        save(1, 1, 1, 1);
        StagedSave staged = storage.stage(2L, bytes(content(2)));
        assertEquals(Set.of("000001.pack", "000002.pack"), segments());

        storage.rebuild();

        assertFalse(segments().contains("000001.pack"));
        staged.commit();
        assertFiles(Map.of(1L, content(1), 2L, content(2)));
    }

    /**
     * What is damaged may still be of use to somebody, so nothing is deleted around it.
     */
    @Test
    void aDamagedFileKeepsItsSegment() throws Exception {
        save(1, 2, 3, 4);
        save(3, 4, 5, 6);
        storage.delete(3L);
        damage(root.resolve("000001.pack"), 24 + 40);
        storage.delete(2L);

        for (int run = 0; run < 2; run++) {
            try (MemoryLogger log = MemoryLogger.capture()) {
                storage.rebuild();
                assertEquals("The file 1 is damaged: the segment " + root.resolve("000001.pack") + " is not compacted",
                        log.getEntries().get(0).getFormattedMessage());
                assertEquals(LogEntry.LogEntryLevel.WARN, log.getEntries().get(0).getLevel());
            }
            assertTrue(segments().contains("000001.pack"));
            assertThrows(StorageFileDamagedException.class, () -> storage.readAsStream(1L));
            assertFalse(storage.isExists(2L));
            assertFalse(storage.isExists(3L));
            assertEquals(content(4), text(storage.readAsStream(4L)));
        }

        storage.save(1L, bytes(content(1)));
        storage.rebuild();
        assertFalse(segments().contains("000001.pack"));
        assertFiles(Map.of(1L, content(1), 4L, content(4), 5L, content(5), 6L, content(6)));
    }

    /**
     * The copies are forced to the disk before they are used: this is the moment between.
     */
    @Test
    void aFileReplacedWhileItIsCopiedIsTheNewOne() throws Exception {
        storage.save(1L, bytes("1"));
        storage.save(2L, bytes("2"));
        save(3, 3, 3);
        storage.delete(3L);
        save(4);
        assertEquals(Set.of("000001.pack", "000002.pack"), segments());
        disk.onForce = () -> {
            storage.save(1L, bytes("replaced"));
            storage.delete(2L);
        };

        storage.rebuild();

        assertEquals(Set.of("000002.pack"), segments());
        assertFiles(Map.of(1L, "replaced", 4L, content(4)));
    }

    /**
     * The reader has looked up the place, and the segment is gone when it opens the file.
     */
    @Test
    void aFileMovedWhileItIsReadIsFound() throws Exception {
        save(1, 1, 1, 2, 2);
        disk.onOpen = () -> storage.rebuild();
        assertEquals(content(1), text(storage.readAsStream(1L)));
        assertEquals(Set.of("000002.pack"), segments());

        save(2, 2, 2);
        disk.onOpen = () -> {
            storage.delete(1L);
            throw new IOException("the segment is gone");
        };
        assertThrows(com.nanolaba.filestorage.StorageFileNotFoundException.class, () -> storage.readAsStream(1L));
    }

    @Test
    void aSegmentThatCantBeDeletedIsDeletedTheNextTime() throws Exception {
        save(1, 1, 1, 1, 2);
        disk.deleteFailure = new IOException("no access");

        try (MemoryLogger log = MemoryLogger.capture()) {
            storage.rebuild();
            LogEntry entry = log.getEntries().get(0);
            assertEquals("Can't delete the compacted segment " + root.resolve("000001.pack") + "; the next rebuild() "
                    + "tries again", entry.getFormattedMessage());
            assertSame(disk.deleteFailure, entry.getThrowable());
            assertEquals(1, log.getEntries().size());
        }
        assertTrue(segments().contains("000001.pack"));
        assertEquals(content(1), text(storage.readAsStream(1L)));

        disk.deleteFailure = null;
        storage.rebuild();
        assertEquals(Set.of("000002.pack"), segments());
        assertFiles(Map.of(1L, content(1), 2L, content(2)));
    }

    /**
     * A system that failed to write a file once may say later that all is written, though it is not.
     */
    @Test
    void nothingIsDeletedOnceTheDiskHasFailed() throws Exception {
        save(1, 1, 1, 1, 2);
        IOException failure = new IOException("disk failure");
        disk.onForce = () -> {
            throw failure;
        };

        StorageException e = assertThrows(StorageException.class, () -> storage.rebuild());
        assertEquals("Can't compact the storage in " + root, e.getMessage());
        assertSame(failure, e.getCause());

        e = assertThrows(StorageException.class, () -> storage.rebuild());
        assertEquals("The disk has failed to keep a file: nothing is compacted until the storage is opened again",
                e.getCause().getMessage());
        assertTrue(segments().contains("000001.pack"));

        storage.close();
        assertFalse(names(root).contains("000002.idx"), "the copies are checked when the storage is opened");
        reopen();
        storage.rebuild();
        assertFalse(segments().contains("000001.pack"));
        assertFiles(Map.of(1L, content(1), 2L, content(2)));
    }

    @Test
    void aCompactionThatCantReadFails() throws Exception {
        save(1, 1, 1, 1, 2);
        disk.onOpen = () -> {
            throw new IOException("can't read");
        };

        StorageException e = assertThrows(StorageException.class, () -> storage.rebuild());

        assertEquals("can't read", e.getCause().getMessage());
        assertFiles(Map.of(1L, content(1), 2L, content(2)));
    }

    @Test
    void theStorageMayBeClosedMeanwhile() throws Exception {
        save(1, 1, 1, 1, 2);
        disk.onForce = () -> storage.close();

        assertThrows(StorageException.class, () -> storage.rebuild());

        assertTrue(segments().contains("000001.pack"));
        reopen();
        assertFiles(Map.of(1L, content(1), 2L, content(2)));
    }
}
