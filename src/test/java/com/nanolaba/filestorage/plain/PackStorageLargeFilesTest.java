package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.memory.MemoryStorage;
import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.Test;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.LongStream;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.plain.PackRoots.contents;
import static com.nanolaba.filestorage.plain.PackRoots.names;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A {@link PackStorage} that keeps the files over 12 bytes in a {@link FileStorage}.
 */
class PackStorageLargeFilesTest extends AbstractStorageTest<PackStorage> {

    private static final String LARGE = "a file of more than 12 bytes";

    private FileStorage files;
    private Path root;

    @Override
    protected PackStorage createStorage(Path dir) throws Exception {
        files = new FileStorage();
        files.setRootDirectory(dir.resolve("files").toString());
        files.setSyncOnSave(false);
        files.init();
        root = dir.resolve("pack");
        return over(files);
    }

    private PackStorage over(IStorage large) throws StorageException {
        PackStorage pack = PackRoots.storage(root);
        pack.setMaxPackedSize(12);
        pack.setLargeStorage(large);
        pack.init();
        return pack;
    }

    @Override
    protected boolean tracksStatistics() {
        return false;
    }

    @Test
    void theSizeOfAFileDecidesWhereItIs() throws Exception {
        storage.save(1L, bytes("123456789012"));
        SaveResult large = storage.save(2L, bytes("1234567890123"));

        assertFalse(files.isExists(1L));
        assertEquals("1234567890123", text(files.readAsStream(2L)));
        assertEquals(13L, large.getBytesSaved());
        assertEquals("1234567890123", text(storage.readAsStream(2L)));
        assertEquals(13L, storage.size(2L));
        assertEquals("23", new String(storage.readTail(2L, 2).bytes(), StandardCharsets.UTF_8));
        assertTrue(storage.isExists(2L));
    }

    @Test
    void aFileMovesWhenItsSizeChanges() throws Exception {
        storage.save(1L, bytes("small"));

        storage.save(1L, bytes(LARGE));
        assertEquals(LARGE, text(storage.readAsStream(1L)));
        assertEquals(Map.of(1L, LARGE), contents(storage));

        storage.save(1L, bytes("small again"));
        assertEquals("small again", text(storage.readAsStream(1L)));
        assertFalse(files.isExists(1L));

        storage.save(1L, bytes(LARGE));
        storage.close();
        storage = over(files);
        assertEquals(Map.of(1L, LARGE), contents(storage));

        storage.delete(1L);
        assertFalse(storage.isExists(1L));
        assertFalse(files.isExists(1L));
    }

    @Test
    void aStagedLargeFileIsHiddenUntilItIsCommitted() throws Exception {
        storage.save(1L, bytes("small"));
        StagedSave staged = storage.stage(1L, bytes(LARGE));
        assertEquals("small", text(storage.readAsStream(1L)));

        staged.commit();
        assertEquals(LARGE, text(storage.readAsStream(1L)));
        assertThrows(IllegalStateException.class, staged::commit);

        StagedSave discarded = storage.stage(2L, bytes(LARGE));
        discarded.discard();
        assertFalse(storage.isExists(2L));
        assertEquals(Set.of("1.dt", "storage.properties"), names(tempDir.resolve("files")));
    }

    @Test
    void aLargeFileIsWritten() throws Exception {
        SaveResult result = storage.write(1L, out -> {
            for (int i = 0; i < 4; i++) {
                out.write("12345".getBytes(StandardCharsets.UTF_8));
                out.flush();
            }
            out.write('!');
            out.close();
        });

        assertEquals(21L, result.getBytesSaved());
        assertEquals("12345123451234512345!", text(files.readAsStream(1L)));
        storage.write(2L, out -> {
            out.write("12345678901".getBytes(StandardCharsets.UTF_8));
            out.write('2');
        });
        assertFalse(files.isExists(2L));
        assertEquals("123456789012", text(storage.readAsStream(2L)));
        assertEquals(Set.of("storage.properties", "storage.lock", "000001.pack"), names(root), "no temporary file is left");
    }

    @Test
    void aLargeWriteThatFailsLeavesNothing() throws Exception {
        assertThrows(StorageException.class, () -> storage.write(1L, out -> {
            out.write(new byte[100]);
            throw new IOException("the generator failed");
        }));

        assertFalse(storage.isExists(1L));
        assertEquals(Set.of("storage.properties", "storage.lock", "000001.pack"), names(root));
    }

    /**
     * So a storage that is there already can become the storage of the larger files.
     */
    @Test
    void theSmallFilesOfTheLargeStorageAreThereToo() throws Exception {
        files.save(1L, bytes("old"));
        files.save(2L, bytes("old too"));

        storage.save(1L, bytes("new"));

        assertEquals(Map.of(1L, "new", 2L, "old too"), contents(storage));
        assertEquals(7L, storage.size(2L));
        storage.delete(2L);
        assertFalse(files.isExists(2L));
    }

    @Test
    void theStatisticsCountBoth() throws Exception {
        MemoryStorage large = new MemoryStorage();
        storage.close();
        storage = over(large);
        storage.save(1L, bytes("12345"));
        storage.save(2L, bytes(LARGE));

        IStorageInfo info = storage.getStorageInfo();

        assertEquals(2L, info.getFileCount());
        assertEquals(5L + LARGE.length(), info.getTotalSize());
        assertEquals(2L, info.getDays(LocalDate.now(), LocalDate.now()).get(0).files());
        assertEquals(5L + LARGE.length(), info.getDays(LocalDate.now(), LocalDate.now()).get(0).bytes());
    }

    @Test
    void rebuildGoesToTheLargeStorageToo() throws Exception {
        List<String> calls = new ArrayList<>();
        storage.close();
        storage = over(new MemoryStorage() {
            @Override
            public void rebuild() {
                calls.add("rebuild");
            }
        });

        storage.rebuild();

        assertEquals(List.of("rebuild"), calls);
    }

    /**
     * The large version is staged when its input turns out to be broken.
     */
    @Test
    void anInputThatCantBeClosedLeavesNothing() throws Exception {
        IOException failure = new IOException("closing");
        InputStream in = new FilterInputStream(bytes(LARGE)) {
            @Override
            public void close() throws IOException {
                throw failure;
            }
        };

        assertSame(failure, assertThrows(StorageException.class, () -> storage.save(1L, in)).getCause());

        assertFalse(storage.isExists(1L));
        storage.save(1L, bytes(LARGE));
        assertEquals(Set.of("1.dt", "storage.properties"), names(Path.of(files.getRootDirectory())));
    }

    /**
     * Files in both places, as after the failure below.
     */
    @Test
    void aFileInBothPlacesIsListedOnce() throws Exception {
        List<Long> ids = LongStream.rangeClosed(-20, 20).map(i -> i * 7919).boxed().toList();
        for (Long id : ids) {
            storage.save(id, bytes("small"));
            files.save(id, bytes(LARGE));
        }
        files.save(1L, bytes(LARGE));

        List<Long> visited = new ArrayList<>();
        storage.forEachId(visited::add);

        assertEquals(1L, visited.remove(ids.size()), "the last one");
        assertEquals(ids, visited);
    }

    /**
     * The new version is saved and hides the old one, so the save is not a failure.
     */
    @Test
    void anOldLargeVersionThatCantBeDeletedIsHidden() throws Exception {
        StorageException failure = new StorageException("no access", 1L);
        boolean[] broken = {false};
        MemoryStorage large = new MemoryStorage() {
            @Override
            public void delete(Long id) throws StorageException {
                if (broken[0]) {
                    throw failure;
                }
                super.delete(id);
            }
        };
        storage.close();
        storage = over(large);
        storage.save(1L, bytes(LARGE));
        broken[0] = true;

        try (MemoryLogger log = MemoryLogger.capture()) {
            storage.save(1L, bytes("small"));

            LogEntry entry = log.getEntries().get(0);
            assertEquals("Can't delete the previous version of the file 1 from the storage of the larger files; the new "
                    + "one hides it", entry.getFormattedMessage());
            assertSame(failure, entry.getThrowable());
        }
        assertEquals(Map.of(1L, "small"), contents(storage));

        // The old version would be back if the new one were deleted alone.
        assertSame(failure, assertThrows(StorageException.class, () -> storage.delete(1L)));
        assertEquals("small", text(storage.readAsStream(1L)));

        broken[0] = false;
        storage.delete(1L);
        assertFalse(storage.isExists(1L));
    }

    /**
     * A file that shrinks between the look at the segments and the look at the large storage is in neither.
     */
    @Test
    void aFileIsFoundWhileItMoves() throws Exception {
        MovingStorage large = new MovingStorage();
        storage.close();
        storage = over(large);

        large.save(1L, bytes(LARGE));
        large.moving = true;
        assertEquals("small", text(storage.readAsStream(1L)));

        large.save(1L, bytes(LARGE));
        storage.delete(1L);
        large.save(1L, bytes(LARGE));
        large.moving = true;
        assertEquals(5L, storage.size(1L));

        storage.delete(1L);
        large.save(1L, bytes(LARGE));
        large.moving = true;
        assertTrue(storage.isExists(1L));

        storage.delete(1L);
        large.save(1L, bytes(LARGE));
        large.moving = true;
        assertArrayEquals(new byte[]{'l'}, storage.readTail(1L, 1).bytes());
    }

    private final class MovingStorage extends MemoryStorage {

        boolean moving;

        private void move(Long id) throws StorageException {
            if (moving) {
                moving = false;
                storage.save(id, bytes("small"));
            }
        }

        @Override
        public InputStream readAsStream(Long id) throws StorageException {
            move(id);
            return super.readAsStream(id);
        }

        @Override
        public com.nanolaba.filestorage.FileTail readTail(Long id, int maxBytes) throws StorageException {
            move(id);
            return super.readTail(id, maxBytes);
        }

        @Override
        public long size(Long id) throws StorageException {
            move(id);
            return super.size(id);
        }

        @Override
        public boolean isExists(Long id) throws StorageException {
            move(id);
            return super.isExists(id);
        }
    }
}
