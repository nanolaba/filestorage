package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.plain.PackRoots.contents;
import static com.nanolaba.filestorage.plain.PackRoots.killed;
import static com.nanolaba.filestorage.plain.PackRoots.names;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a {@link PackStorage} forces to the disk, and what is left when that fails.
 */
class PackStorageDurabilityTest {

    @TempDir
    Path tempDir;

    private final List<String> events = new ArrayList<>();
    private final Recording disk = new Recording();

    private final class Recording extends PackDisk {

        IOException failure;
        boolean closing;

        Recording() {
            directorySync = new DirectorySync() {
                @Override
                FileChannel open(Path directory) {
                    events.add("open " + tempDir.relativize(directory));
                    return new RecordingChannel(events);
                }
            };
            directorySync.windows = false;
        }

        @Override
        void force(RandomAccessFile file) throws IOException {
            events.add("force a file of " + file.length());
            if (closing) {
                file.close();
            }
            if (failure != null) {
                throw failure;
            }
        }

        @Override
        void delete(Path file) throws IOException {
            events.add("delete " + file.getFileName());
            super.delete(file);
        }
    }

    private PackStorage opened(boolean sync) throws StorageException {
        PackStorage storage = PackRoots.storage(tempDir.resolve("pack"));
        storage.disk = disk;
        storage.setSyncOnSave(sync);
        storage.setSegmentSize(200);
        storage.init();
        return storage;
    }

    /**
     * A closed file can't be forced, which shows that the system is asked to.
     */
    @Test
    void theFileIsForced() throws Exception {
        RandomAccessFile file = new RandomAccessFile(tempDir.resolve("file").toFile(), "rw");
        new PackDisk().force(file);
        file.close();

        assertThrows(IOException.class, () -> new PackDisk().force(file));
    }

    @Test
    void aNewSegmentIsForcedBeforeItIsUsed() throws Exception {
        opened(false).close();
        long format = Files.size(tempDir.resolve("pack/storage.properties"));

        assertEquals(List.of("force a file of " + format, "open pack", "force true", "close",
                "force a file of 24", "open pack", "force true", "close", "force a file of 24"), events);
        events.clear();

        opened(false).close();
        assertEquals(List.of("force a file of 24"), events);
    }

    @Test
    void everyChangeIsForced() throws Exception {
        try (PackStorage storage = opened(true)) {
            events.clear();
            storage.save(1L, bytes("1"));
            assertEquals(List.of("force a file of 72"), events);
            StagedSave staged = storage.stage(1L, bytes("2"));
            staged.commit();
            assertEquals(List.of("force a file of 72", "force a file of 120", "force a file of 160"), events);
            events.clear();

            storage.delete(1L);
            assertEquals(List.of("force a file of 200"), events);
            events.clear();

            storage.delete(1L);
            assertEquals(List.of(), events, "nothing to delete");

            storage.save(2L, bytes("2"));
            assertEquals(List.of("force a file of 200", "force a file of 24", "open pack", "force true", "close",
                    "force a file of 72"), events);
        }
    }

    /**
     * Only the last segment may end anywhere after a power loss.
     */
    @Test
    void withoutSyncOnlyAFullSegmentIsForced() throws Exception {
        try (PackStorage storage = opened(false)) {
            events.clear();
            for (int i = 0; i < 3; i++) {
                storage.save(1L, bytes("1"));
            }
            storage.stage(2L, bytes("")).discard();
            assertEquals(List.of(), events);

            storage.save(1L, bytes("1"));
            assertEquals(List.of("force a file of 208", "force a file of 24", "open pack", "force true", "close"), events);
        }
    }

    /**
     * The old segment is deleted once the copies of its files and of its marks are on the disk, its list first: a segment
     * without a list is read, a list without a segment would stay.
     */
    @Test
    void theCopiesAreForcedBeforeTheirSegmentIsDeleted() throws Exception {
        try (PackStorage storage = opened(false)) {
            for (int i = 0; i < 4; i++) {
                storage.save(1L, bytes("1"));
            }
            storage.save(2L, bytes("2"));
            events.clear();

            storage.rebuild();

            assertEquals(List.of("force a file of 120", "force a file of 120", "delete 000001.idx", "delete 000001.pack",
                    "open pack", "force true", "close"), events);
        }
    }

    @Test
    void aSaveThatCantBeForcedLeavesThePreviousVersion() throws Exception {
        Path root = tempDir.resolve("pack");
        try (PackStorage storage = opened(true)) {
            storage.save(1L, bytes("version 1"));
            StagedSave staged = storage.stage(1L, bytes("staged"));
            long size = Files.size(root.resolve("000001.pack"));
            disk.failure = new IOException("disk failure");

            StorageException e = assertThrows(StorageException.class, () -> storage.save(1L, bytes("version 2")));
            assertEquals("Can't save file for id '1'", e.getMessage());
            assertEquals(1L, e.getFileId());
            assertSame(disk.failure, e.getCause());
            assertSame(disk.failure, assertThrows(StorageException.class, staged::commit).getCause());
            assertSame(disk.failure, assertThrows(StorageException.class,
                    () -> storage.stage(1L, bytes("version 3"))).getCause());
            e = assertThrows(StorageException.class, () -> storage.delete(1L));
            assertEquals("Can't delete file for id '1'", e.getMessage());
            assertEquals(1L, e.getFileId());
            assertSame(disk.failure, e.getCause());

            assertEquals(size, Files.size(root.resolve("000001.pack")), "nothing of it is left");
            assertEquals(Map.of(1L, "version 1"), contents(storage));
            assertEquals(Map.of(1L, "version 1"), contents(killed(root)));

            disk.failure = null;
            staged.commit();
            assertEquals(Map.of(1L, "staged"), contents(storage));
            assertEquals(Map.of(1L, "staged"), contents(killed(root)));
        }
    }

    @Test
    void aFailureToRemoveTheRestIsKeptToo() throws Exception {
        try (PackStorage storage = opened(true)) {
            disk.failure = new IOException("disk failure");
            disk.closing = true;

            StorageException e = assertThrows(StorageException.class, () -> storage.save(1L, bytes("1")));

            assertSame(disk.failure, e.getCause());
            assertEquals(1, disk.failure.getSuppressed().length);
        }
    }

    /**
     * A save that needs a new segment fails like any other and is tried again.
     */
    @Test
    void aFullSegmentThatCantBeForcedStaysTheLast() throws Exception {
        Path root = tempDir.resolve("pack");
        try (PackStorage storage = opened(false)) {
            for (int i = 0; i < 4; i++) {
                storage.save(1L, bytes("1"));
            }
            disk.failure = new IOException("disk failure");
            assertThrows(StorageException.class, () -> storage.save(2L, bytes("2")));
            assertFalse(names(root).contains("000002.pack"));

            disk.failure = null;
            storage.save(2L, bytes("2"));
            assertTrue(names(root).contains("000002.pack"));
            assertEquals(Map.of(1L, "1", 2L, "2"), contents(storage));
        }
    }

    @Test
    void aFailureAtTheEndIsLogged() throws Exception {
        Path root = tempDir.resolve("pack");
        PackStorage storage = opened(false);
        storage.save(1L, bytes("1"));
        disk.failure = new IOException("disk failure");

        try (MemoryLogger log = MemoryLogger.capture()) {
            storage.close();

            assertEquals("Can't write the last files of the storage in " + root + " to the disk",
                    log.getEntries().get(0).getFormattedMessage());
            assertSame(disk.failure, log.getEntries().get(0).getThrowable());
        }
        assertEquals(Map.of(1L, "1"), contents(root), "it is not open any more");
    }
}
