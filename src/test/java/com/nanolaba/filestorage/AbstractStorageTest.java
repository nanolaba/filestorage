package com.nanolaba.filestorage;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static com.nanolaba.filestorage.TestStreams.MB;
import static com.nanolaba.filestorage.TestStreams.PseudoRandomInputStream;
import static com.nanolaba.filestorage.TestStreams.assertSameContent;
import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

/**
 * The {@link IStorage} contract: every implementation runs these tests.
 */
public abstract class AbstractStorageTest<T extends IStorage> {

    /**
     * {@code -Dfilestorage.largeFileMb=5000} checks a file over 4 GB (the gzip trailer keeps the size modulo 2^32).
     */
    private static final long LARGE_FILE_SIZE = Long.getLong("filestorage.largeFileMb", 64L) * MB;

    @TempDir
    protected Path tempDir;

    protected T storage;

    protected abstract T createStorage(Path dir) throws Exception;

    /**
     * The largest file the storage can hold.
     */
    protected long maxFileSize() {
        return Long.MAX_VALUE;
    }

    /**
     * Whether the storage keeps the history by day; false for one that is set up without statistics.
     */
    protected boolean tracksStatistics() {
        return true;
    }

    /**
     * Whether the storage can read the end of a file alone.
     */
    protected boolean readsTails() {
        return true;
    }

    @Test
    void theDaysAddUpToTheStoredFiles() throws Exception {
        assumeTrue(tracksStatistics());
        storage.save(1L, bytes("12345"));
        storage.save(2L, bytes("123"));
        storage.save(1L, bytes("12"));
        storage.delete(2L);

        IStorageInfo info = storage.getStorageInfo();
        List<DayInfo> days = info.getDays(LocalDate.MIN, LocalDate.MAX);
        assertEquals(3L, days.stream().mapToLong(DayInfo::addedFiles).sum());
        assertEquals(2L, days.stream().mapToLong(DayInfo::removedFiles).sum());
        assertEquals(info.getFileCount(), days.get(days.size() - 1).files());
        assertEquals(info.getTotalSize(), days.get(days.size() - 1).bytes());
    }

    @BeforeEach
    void createStorage() throws Exception {
        storage = createStorage(tempDir);
    }

    @AfterEach
    void closeStorage() throws Exception {
        if (storage instanceof AutoCloseable) {
            ((AutoCloseable) storage).close();
        }
    }

    @Test
    void savedFileIsReadBack() throws Exception {
        assertFalse(storage.isExists(1L));

        storage.save(1L, bytes("123"));

        assertTrue(storage.isExists(1L));
        assertEquals("123", text(storage.readAsStream(1L)));
        assertEquals(3L, storage.size(1L));

        storage.delete(1L);
        assertFalse(storage.isExists(1L));
    }

    @Test
    void saveReportsTheBytesOfTheInput() throws Exception {
        assertEquals(5L, storage.save(1L, bytes("12345")).getBytesSaved());
    }

    /**
     * The hash of the content as it was given, whatever the storage keeps on disk.
     */
    @Test
    void saveReportsTheSha256OfTheInput() throws Exception {
        assertEquals("a665a45920422f9d417e4867efdc4fb8a04a1f3fff1fa07e998e86f7f7a27ae3",
                storage.save(1L, bytes("123")).getSha256());
        assertEquals("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
                storage.save(2L, bytes("")).getSha256());
    }

    @Test
    void readWritesTheFileToTheStream() throws Exception {
        storage.save(1L, bytes("123"));

        ByteArrayOutputStream out = new ByteArrayOutputStream();
        storage.read(1L, out);

        assertEquals("123", out.toString(StandardCharsets.UTF_8));
    }

    @Test
    void saveReplacesTheFileWithTheSameId() throws Exception {
        storage.save(1L, bytes("first version"));
        storage.save(1L, bytes("second"));

        assertEquals("second", text(storage.readAsStream(1L)));
        assertEquals(6L, storage.size(1L));
    }

    @Test
    void saveClosesTheInput() throws Exception {
        ClosingAwareInputStream in = new ClosingAwareInputStream("123");

        storage.save(1L, in);

        assertTrue(in.closed);
    }

    @Test
    void aStagedFileIsHiddenUntilItIsCommitted() throws Exception {
        storage.save(1L, bytes("version 1"));

        StagedSave staged = storage.stage(1L, bytes("version 22"));

        assertEquals("version 1", text(storage.readAsStream(1L)));
        assertEquals(9L, storage.size(1L));
        assertEquals(10L, staged.getResult().getBytesSaved());

        staged.commit();

        assertEquals("version 22", text(storage.readAsStream(1L)));
        assertEquals(10L, storage.size(1L));
    }

    @Test
    void aStagedNewFileDoesNotExistUntilItIsCommitted() throws Exception {
        StagedSave staged = storage.stage(1L, bytes("123"));

        assertFalse(storage.isExists(1L));
        assertThrows(StorageFileNotFoundException.class, () -> storage.readAsStream(1L));

        staged.commit();

        assertEquals("123", text(storage.readAsStream(1L)));
    }

    @Test
    void aDiscardedFileLeavesThePreviousVersion() throws Exception {
        storage.save(1L, bytes("version 1"));
        StagedSave staged = storage.stage(1L, bytes("version 2"));

        staged.discard();

        assertEquals("version 1", text(storage.readAsStream(1L)));
        assertThrows(IllegalStateException.class, staged::commit);
        assertEquals("version 1", text(storage.readAsStream(1L)));
    }

    @Test
    void closingAStagedFileDiscardsItUnlessItIsCommitted() throws Exception {
        try (StagedSave staged = storage.stage(1L, bytes("discarded"))) {
            assertEquals(9L, staged.getResult().getBytesSaved());
        }
        assertFalse(storage.isExists(1L));

        try (StagedSave staged = storage.stage(1L, bytes("committed"))) {
            staged.commit();
        }
        assertEquals("committed", text(storage.readAsStream(1L)));
    }

    @Test
    void aStagedFileIsCommittedOnce() throws Exception {
        StagedSave staged = storage.stage(1L, bytes("123"));
        staged.commit();

        assertThrows(IllegalStateException.class, staged::commit);
    }

    @Test
    void stagingClosesTheInputAndReportsItsHash() throws Exception {
        ClosingAwareInputStream in = new ClosingAwareInputStream("123");

        StagedSave staged = storage.stage(1L, in);

        assertTrue(in.closed);
        assertEquals("a665a45920422f9d417e4867efdc4fb8a04a1f3fff1fa07e998e86f7f7a27ae3",
                staged.getResult().getSha256());
        staged.discard();
    }

    @Test
    void aFailedStagingLeavesThePreviousVersion() throws Exception {
        storage.save(1L, bytes("version 1"));
        TestStreams.BrokenInputStream in = new TestStreams.BrokenInputStream(10_000);

        assertThrows(StorageException.class, () -> storage.stage(1L, in));

        assertTrue(in.isClosed());
        assertEquals("version 1", text(storage.readAsStream(1L)));
    }

    @Test
    void forEachIdVisitsEveryStoredFile() throws Exception {
        for (long id : new long[]{0, 1, 22, 1234, 1234567, -5, -1234, Long.MAX_VALUE, Long.MIN_VALUE}) {
            storage.save(id, bytes("file " + id));
        }
        storage.delete(22L);
        storage.stage(333L, bytes("staged, not committed"));

        Set<Long> ids = new HashSet<>();
        storage.forEachId(ids::add);

        assertEquals(Set.of(0L, 1L, 1234L, 1234567L, -5L, -1234L, Long.MAX_VALUE, Long.MIN_VALUE), ids);
    }

    @Test
    void aFailureOfTheIdActionStopsTheWalk() throws Exception {
        storage.save(1L, bytes("1"));
        storage.save(2L, bytes("2"));
        StorageException failure = new StorageException("no database", null);
        List<Long> visited = new ArrayList<>();

        StorageException e = assertThrows(StorageException.class, () -> storage.forEachId(id -> {
            visited.add(id);
            throw failure;
        }));

        assertSame(failure, e);
        assertEquals(1, visited.size());
    }

    @Test
    void writeSavesWhatTheWriterWrites() throws Exception {
        storage.save(1L, bytes("version 1"));

        SaveResult result = storage.write(1L, out -> out.write("123".getBytes(StandardCharsets.UTF_8)));

        assertEquals("123", text(storage.readAsStream(1L)));
        assertEquals(3L, storage.size(1L));
        assertEquals(3L, result.getBytesSaved());
        assertEquals("a665a45920422f9d417e4867efdc4fb8a04a1f3fff1fa07e998e86f7f7a27ae3", result.getSha256());
    }

    /**
     * A ZipOutputStream and many other wrappers close the stream under them.
     */
    @Test
    void theWriterMayCloseTheStream() throws Exception {
        storage.write(1L, out -> {
            out.write("12".getBytes(StandardCharsets.UTF_8));
            out.close();
        });

        assertEquals("12", text(storage.readAsStream(1L)));
    }

    @Test
    void aFailedWriteLeavesThePreviousVersion() throws Exception {
        storage.save(1L, bytes("version 1"));

        StorageException e = assertThrows(StorageException.class, () -> storage.write(1L, out -> {
            out.write(new byte[100_000]);
            throw new IOException("the generator failed");
        }));

        assertEquals("the generator failed", rootCause(e).getMessage());
        assertEquals("version 1", text(storage.readAsStream(1L)));
        assertEquals(9L, storage.size(1L));
    }

    private static Throwable rootCause(Throwable e) {
        while (e.getCause() != null) {
            e = e.getCause();
        }
        return e;
    }

    @Test
    void theEndOfAFileIsReadWithTheSizeOfTheFile() throws Exception {
        assumeTrue(readsTails());
        storage.save(1L, bytes("0123456789"));

        FileTail tail = storage.readTail(1L, 4);

        assertEquals(10L, tail.fileSize());
        assertEquals("6789", new String(tail.bytes(), StandardCharsets.UTF_8));
        assertEquals(10L, storage.readTail(1L, 0).fileSize());
        assertEquals(0, storage.readTail(1L, 0).bytes().length);
    }

    @Test
    void theEndOfAShortFileIsTheWholeFile() throws Exception {
        assumeTrue(readsTails());
        storage.save(1L, bytes("0123456789"));
        storage.save(2L, bytes(""));

        assertEquals("0123456789", new String(storage.readTail(1L, 10).bytes(), StandardCharsets.UTF_8));
        assertEquals("0123456789", new String(storage.readTail(1L, 11).bytes(), StandardCharsets.UTF_8));
        assertEquals(10L, storage.readTail(1L, 11).fileSize());
        assertEquals(0, storage.readTail(2L, 4).bytes().length);
        assertEquals(0L, storage.readTail(2L, 4).fileSize());
    }

    @Test
    void theEndOfAMissingFileCanNotBeRead() throws Exception {
        assumeTrue(readsTails());
        storage.save(1L, bytes("123"));

        StorageException e = assertThrows(StorageFileNotFoundException.class, () -> storage.readTail(7L, 4));

        assertEquals(7L, e.getFileId());
        assertThrows(NullPointerException.class, () -> storage.readTail(null, 4));
        assertThrows(IllegalArgumentException.class, () -> storage.readTail(1L, -1));
    }

    @Test
    void sizeOfAMissingFileIsZero() throws Exception {
        assertEquals(0L, storage.size(1L));
    }

    @Test
    void readingAMissingFileFails() {
        StorageException e = assertThrows(StorageFileNotFoundException.class, () -> storage.readAsStream(7L));
        assertEquals(7L, e.getFileId());

        e = assertThrows(StorageFileNotFoundException.class, () -> storage.read(7L, new ByteArrayOutputStream()));
        assertEquals(7L, e.getFileId());
    }

    @Test
    void deletingAMissingFileDoesNothing() throws Exception {
        storage.save(1L, bytes("123"));

        storage.delete(2L);

        assertTrue(storage.isExists(1L));
    }

    @Test
    void nullIdIsRejected() {
        assertThrows(NullPointerException.class, () -> storage.save(null, bytes("123")));
        assertThrows(NullPointerException.class, () -> storage.isExists(null));
    }

    @Test
    void concurrentSavesAreAllKept() throws Exception {
        // From 1000 on ten ids share a directory of a FileStorage, which several threads then create at once.
        int first = 1000;
        int files = 300;

        inParallel(files, i -> storage.save(first + i, bytes("file " + i)));

        if (tracksStatistics()) {
            assertEquals(files, storage.getStorageInfo().getFileCount());
        }
        for (long i = 0; i < files; i++) {
            assertEquals("file " + i, text(storage.readAsStream(first + i)));
        }
    }

    @Test
    void largeFileIsReadBackUnchanged() throws Exception {
        assumeTrue(LARGE_FILE_SIZE <= maxFileSize(), "the storage can't hold a file this large");

        try (InputStream in = new PseudoRandomInputStream(LARGE_FILE_SIZE, 42)) {
            storage.save(1L, in);
        }

        try (InputStream expected = new PseudoRandomInputStream(LARGE_FILE_SIZE, 42);
             InputStream actual = storage.readAsStream(1L)) {
            assertSameContent(expected, actual);
        }
        assertEquals(LARGE_FILE_SIZE, storage.size(1L));
    }

    public interface Task {
        void run(long index) throws Exception;
    }

    /**
     * Runs the task for indexes 0..count-1 on 8 threads; fails with the first failure of any of them.
     */
    public static void inParallel(int count, Task task) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(8);
        try {
            List<Future<?>> futures = new ArrayList<>(count);
            for (long i = 0; i < count; i++) {
                long index = i;
                futures.add(pool.submit(() -> {
                    task.run(index);
                    return null;
                }));
            }
            for (Future<?> future : futures) {
                try {
                    future.get();
                } catch (ExecutionException e) {
                    throw new AssertionError("A parallel task failed", e.getCause());
                }
            }
        } finally {
            pool.shutdownNow();
        }
    }

    private static final class ClosingAwareInputStream extends ByteArrayInputStream {

        boolean closed;

        ClosingAwareInputStream(String s) {
            super(s.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
