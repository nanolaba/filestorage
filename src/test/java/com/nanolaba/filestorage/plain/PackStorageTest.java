package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.plain.PackRoots.contents;
import static com.nanolaba.filestorage.plain.PackRoots.damage;
import static com.nanolaba.filestorage.plain.PackRoots.names;
import static com.nanolaba.filestorage.plain.PackRoots.opened;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A {@link PackStorage} without a storage for larger files.
 */
class PackStorageTest extends AbstractStorageTest<PackStorage> {

    private static final int MB = 1024 * 1024;

    private Path root;

    @Override
    protected PackStorage createStorage(Path dir) throws Exception {
        root = dir.resolve("pack");
        return opened(root);
    }

    @Override
    protected long maxFileSize() {
        return MB;
    }

    @Override
    protected boolean tracksStatistics() {
        return false;
    }

    @Test
    void manyFilesAreInOneFile() throws Exception {
        for (long id = 0; id < 500; id++) {
            storage.save(id * 1_000_003, bytes("file " + id));
        }

        assertEquals(Set.of("storage.properties", "storage.lock", "000001.pack"), names(root));
        storage.close();
        assertEquals(Set.of("storage.properties", "storage.lock", "000001.pack", "000001.idx"), names(root));
    }

    @Test
    void theFilesAreThereAfterARestart() throws Exception {
        storage.save(1L, bytes("one"));
        storage.save(2L, bytes("two"));
        storage.save(1L, bytes("one again"));
        storage.save(3L, bytes("three"));
        storage.delete(3L);
        storage.save(4L, bytes(""));
        try (StagedSave staged = storage.stage(5L, bytes("five"))) {
            staged.commit();
        }
        storage.stage(6L, bytes("never committed"));
        Map<Long, String> expected = Map.of(1L, "one again", 2L, "two", 4L, "", 5L, "five");
        assertEquals(expected, contents(storage));

        for (int restart = 0; restart < 3; restart++) {
            storage.close();
            storage = opened(root);
            assertEquals(expected, contents(storage));
        }

        storage.save(7L, bytes("seven"));
        storage.close();
        storage = opened(root);
        assertEquals("seven", text(storage.readAsStream(7L)));
        assertEquals("one again", text(storage.readAsStream(1L)));
    }

    @Test
    void aContentThatIsTooLongIsRefused() throws Exception {
        storage.save(1L, new ByteArrayInputStream(new byte[MB]));
        assertEquals(MB, storage.size(1L));

        String message = "The content for id '1' is longer than 1048576 bytes, and there is no largeStorage for it";
        StorageException e = assertThrows(StorageException.class,
                () -> storage.save(1L, new ByteArrayInputStream(new byte[MB + 1])));
        assertEquals(message, e.getMessage());
        assertEquals(1L, e.getFileId());
        assertEquals(message, assertThrows(StorageException.class,
                () -> storage.stage(1L, new ByteArrayInputStream(new byte[MB + 1]))).getMessage());
        assertEquals(message, assertThrows(StorageException.class,
                () -> storage.write(1L, out -> out.write(new byte[MB + 1]))).getMessage());

        assertEquals(MB, storage.size(1L));
        assertEquals(MB, storage.write(1L, out -> out.write(new byte[MB])).getBytesSaved());
    }

    /**
     * It is refused anyway, so it must not fill the disk before.
     */
    @Test
    void aContentThatIsTooLongIsNotKeptWhileItIsWritten() {
        assertThrows(StorageException.class, () -> storage.write(1L, out -> {
            for (int i = 0; i < 3; i++) {
                out.write(new byte[MB]);
                assertEquals(Set.of("storage.properties", "storage.lock", "000001.pack"), names(root));
            }
        }));
    }

    @Test
    void anInputThatCantBeClosedSavesNothing() throws Exception {
        storage.save(1L, bytes("version 1"));
        InputStream in = new ByteArrayInputStream(new byte[3]) {
            @Override
            public void close() throws IOException {
                throw new IOException("can't close");
            }
        };

        StorageException e = assertThrows(StorageException.class, () -> storage.save(1L, in));

        assertEquals("Can't save file for id '1'", e.getMessage());
        assertEquals("can't close", e.getCause().getMessage());
        assertEquals("version 1", text(storage.readAsStream(1L)));
    }

    @Test
    void aWriterThatFailsIsTheCause() {
        StorageException e = assertThrows(StorageException.class, () -> storage.write(7L, out -> {
            throw new IOException("no paper");
        }));

        assertEquals("Can't save file for id '7'", e.getMessage());
        assertEquals("no paper", e.getCause().getMessage());
        assertEquals(7L, e.getFileId());
        assertThrows(NullPointerException.class, () -> storage.write(null, out -> { }));
    }

    @Test
    void aStreamThatCantBeWrittenIsTheCause() throws Exception {
        storage.save(7L, bytes("123"));

        StorageException e = assertThrows(StorageException.class, () -> storage.read(7L, new java.io.OutputStream() {
            @Override
            public void write(int b) throws IOException {
                throw new IOException("the client went away");
            }
        }));

        assertEquals("Can't read file for id '7'", e.getMessage());
        assertEquals("the client went away", e.getCause().getMessage());
        assertEquals(7L, e.getFileId());
    }

    /**
     * The entry of the first file begins at 24, its content at 64.
     */
    @Test
    void aDamagedFileIsRecognized() throws Exception {
        storage.save(1L, bytes("damaged"));
        storage.save(2L, bytes("intact"));
        damage(root.resolve("000001.pack"), 24 + 40);

        assertDamaged();
        assertEquals("intact", text(storage.readAsStream(2L)));

        storage.save(1L, bytes("saved again"));
        assertEquals("saved again", text(storage.readAsStream(1L)));
    }

    @Test
    void aDamagedHeaderIsRecognized() throws Exception {
        storage.save(1L, bytes("damaged"));
        damage(root.resolve("000001.pack"), 24);
        assertDamaged();
    }

    /**
     * Not the file of another id, whatever is at its place.
     */
    @Test
    void theFileOfAnotherIdIsADamagedOne() throws Exception {
        storage.save(1L, bytes("damaged"));
        try (PackStorage other = opened(tempDir.resolve("other"))) {
            other.save(2L, bytes("another"));
        }
        long salt = PackSegment.open(root.resolve("000001.pack")).salt();
        byte[] content = "another".getBytes(StandardCharsets.UTF_8);
        PackRoots.overwrite(root.resolve("000001.pack"), 24,
                PackEntry.content(PackEntry.Kind.FILE, 2L, 24, content).encode(salt, content));
        assertDamaged();
    }

    private void assertDamaged() throws StorageException {
        for (Executable reading : List.<Executable>of(
                () -> storage.readAsStream(1L),
                () -> storage.read(1L, new ByteArrayOutputStream()),
                () -> storage.readTail(1L, 1))) {
            assertEquals(1L, assertThrows(StorageFileDamagedException.class, reading).getFileId());
        }
        assertTrue(storage.isExists(1L));
        assertEquals(7L, storage.size(1L));
    }

    @Test
    void aMissingSegmentIsAFailure() throws Exception {
        storage.save(1L, bytes("1"));
        Path pack = root.resolve("000001.pack");
        storage.close();
        storage = PackRoots.storage(root);
        storage.disk = new PackDisk() {
            @Override
            java.nio.channels.FileChannel open(Path file) throws IOException {
                throw new IOException("no disk");
            }
        };
        storage.init();

        StorageException e = assertThrows(StorageException.class, () -> storage.readAsStream(1L));

        assertEquals("Can't read file for id '1'", e.getMessage());
        assertEquals("no disk", e.getCause().getMessage());
        assertEquals(1L, e.getFileId());
        assertFalse(e instanceof StorageFileDamagedException);
        assertTrue(Files.exists(pack));
    }

    @Test
    void aFullSegmentIsFollowedByTheNext() throws Exception {
        storage.close();
        storage = opened(root, 200);
        // 24 bytes and three entries of 64.
        for (long id = 1; id <= 7; id++) {
            storage.save(id, bytes("contents of file no. " + id));
        }

        assertEquals(Set.of("storage.properties", "storage.lock", "000001.pack", "000001.idx", "000002.pack",
                "000002.idx", "000003.pack"), names(root));
        assertEquals(24 + 3 * 64, Files.size(root.resolve("000001.pack")));
        assertEquals(24 + 3 * 64, Files.size(root.resolve("000002.pack")));
        assertEquals(24 + 64, Files.size(root.resolve("000003.pack")));
        assertEquals(3 * 40, Files.size(root.resolve("000001.idx")));
        Map<Long, String> expected = contents(storage);
        assertEquals(7, expected.size());
        assertEquals("contents of file no. 1", expected.get(1L));

        storage.close();
        storage = opened(root, 200);
        assertEquals(expected, contents(storage));
        storage.save(8L, bytes("contents of file no. 8"));
        assertEquals(24 + 2 * 64, Files.size(root.resolve("000003.pack")), "the last segment goes on");
    }

    /**
     * It is full once it holds the set size.
     */
    @Test
    void aSegmentIsFullAtItsSize() throws Exception {
        storage.close();
        storage = opened(root, 24 + 64);
        storage.save(1L, bytes("contents of file no. 1"));
        assertFalse(names(root).contains("000002.pack"));

        storage.save(2L, bytes("contents of file no. 2"));

        assertTrue(names(root).contains("000002.pack"));
        assertEquals(24 + 64, Files.size(root.resolve("000001.pack")));
    }

    @Test
    void aVersionStagedInAFullSegmentIsCommitted() throws Exception {
        storage.close();
        storage = opened(root, 100);
        StagedSave staged = storage.stage(1L, bytes("version 2"));
        storage.save(1L, bytes("version 1"));
        storage.save(2L, bytes("next segment"));
        assertTrue(names(root).contains("000002.pack"));

        staged.commit();

        assertEquals("version 2", text(storage.readAsStream(1L)));
        storage.close();
        assertEquals(Map.of(1L, "version 2", 2L, "next segment"), contents(root));
    }

    @Test
    void aStagedFileIsDiscardedOnce() throws Exception {
        StagedSave committed = storage.stage(1L, bytes("1"));
        committed.commit();
        committed.discard();
        assertEquals("The file for id '1' is committed already",
                assertThrows(IllegalStateException.class, committed::commit).getMessage());
        assertEquals("1", text(storage.readAsStream(1L)));

        StagedSave discarded = storage.stage(2L, bytes("2"));
        discarded.discard();
        discarded.close();
        assertEquals("The file for id '2' is discarded already",
                assertThrows(IllegalStateException.class, discarded::commit).getMessage());
    }

    /**
     * An interrupt closes a FileChannel, so what all threads write to must not be one.
     */
    @Test
    void anInterruptedThreadFinishesItsSave() throws Exception {
        Thread.currentThread().interrupt();
        try {
            storage.save(1L, bytes("1"));
        } finally {
            assertTrue(Thread.interrupted(), "the interrupt is left to the caller");
        }

        storage.save(2L, bytes("2"));
        assertEquals(Map.of(1L, "1", 2L, "2"), contents(storage));
    }

    @Test
    void theStatisticsCountTheFiles() throws Exception {
        storage.save(1L, bytes("12345"));
        storage.save(2L, bytes("123"));
        storage.save(1L, bytes("12"));
        storage.save(3L, bytes("1"));
        storage.delete(3L);

        IStorageInfo info = storage.getStorageInfo();

        assertEquals(2L, info.getFileCount());
        assertEquals(5L, info.getTotalSize());
        assertNull(info.getLastRebuild());
        assertEquals(ZoneId.systemDefault(), info.getZone());
        assertEquals(Files.getLastModifiedTime(root.resolve("storage.properties")).toInstant(), info.getCreated());
        List<DayInfo> days = info.getDays(LocalDate.MIN, LocalDate.MAX);
        DayInfo today = days.get(days.size() - 1);
        assertEquals(2L, today.files());
        assertEquals(5L, today.bytes());
        assertFalse(today.exact());
    }

    /**
     * Every thread changes files of its own, so it knows what must be there, while the segments fill and are compacted.
     */
    @Test
    void savesDeletesReadsAndCompactionsGoTogether() throws Exception {
        storage.close();
        storage = opened(root, 4000);
        AtomicBoolean done = new AtomicBoolean();
        Thread compaction = new Thread(() -> {
            while (!done.get()) {
                try {
                    storage.rebuild();
                } catch (StorageException e) {
                    throw new IllegalStateException(e);
                }
            }
        });
        Throwable[] failure = new Throwable[1];
        compaction.setUncaughtExceptionHandler((thread, e) -> failure[0] = e);
        compaction.start();
        try {
            inParallel(8, thread -> {
                java.util.Random random = new java.util.Random(thread);
                String[] expected = new String[20];
                for (int i = 0; i < 600; i++) {
                    int file = random.nextInt(expected.length);
                    long id = thread * 1000 + file;
                    switch (random.nextInt(4)) {
                        case 0 -> {
                            storage.delete(id);
                            expected[file] = null;
                        }
                        case 1 -> {
                            String content = "staged " + i + " of " + id;
                            try (StagedSave staged = storage.stage(id, bytes(content))) {
                                if (random.nextBoolean()) {
                                    staged.commit();
                                    expected[file] = content;
                                }
                            }
                        }
                        default -> {
                            expected[file] = "version " + i + " of " + id;
                            storage.save(id, bytes(expected[file]));
                        }
                    }
                    int other = random.nextInt(expected.length);
                    assertEquals(expected[other] != null, storage.isExists(thread * 1000 + other));
                    if (expected[other] != null) {
                        assertEquals(expected[other], text(storage.readAsStream(thread * 1000 + other)));
                    }
                }
            });
        } finally {
            done.set(true);
            compaction.join();
        }
        assertNull(failure[0]);

        Map<Long, String> expected = contents(storage);
        assertEquals(expected, contents(PackRoots.killed(root)));
        storage.close();
        assertEquals(expected, contents(root));
    }

    @Test
    void theEndIsReadOfOneVersion() throws Exception {
        storage.save(1L, bytes("0123456789"));
        assertArrayEquals(new byte[]{'8', '9'}, storage.readTail(1L, 2).bytes());
    }
}
