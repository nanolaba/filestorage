package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.TestStreams.BrokenInputStream;
import com.nanolaba.filestorage.memory.MemoryStorage;
import com.nanolaba.filestorage.plain.FileStorage;
import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.zip.Deflater;
import java.util.zip.GZIPOutputStream;

import static com.nanolaba.filestorage.TestStreams.KB;
import static com.nanolaba.filestorage.TestStreams.MB;
import static com.nanolaba.filestorage.TestStreams.startsIncompressible;
import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.compressibleText;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.gzip.GzipCompressingInputStreamTest.gunzip;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class GzipProxyStorageTest {

    /**
     * Without tails the sizes are kept in the filesize storage, which most tests here are about; the sizes found at
     * the end of the files are tested by {@link GzipProxyStorageSizeTest}.
     */
    private final MemoryStorage originalStorage = new StorageWithoutTails();
    private final MemoryStorage filesizeStorage = new MemoryStorage();
    private final GzipProxyStorage storage = new GzipProxyStorage();

    {
        storage.setOriginalStorage(originalStorage);
        storage.setFilesizeStorage(filesizeStorage);
    }

    @Test
    void theOriginalStorageHoldsAStandardGzip() throws Exception {
        byte[] input = compressibleText(100 * KB, 1);

        storage.save(1L, new ByteArrayInputStream(input));

        byte[] stored = originalStorage.readAsStream(1L).readAllBytes();
        assertTrue(stored.length < input.length / 2, "compressed to " + stored.length);
        assertArrayEquals(input, gunzip(stored));
    }

    @Test
    void gzipWrittenByOtherToolsIsRead() throws Exception {
        byte[] input = compressibleText(100 * KB, 2);
        ByteArrayOutputStream gzip = new ByteArrayOutputStream();
        try (GZIPOutputStream out = new GZIPOutputStream(gzip)) {
            out.write(input);
        }
        originalStorage.save(1L, new ByteArrayInputStream(gzip.toByteArray()));

        try (InputStream in = storage.readAsStream(1L)) {
            assertArrayEquals(input, in.readAllBytes());
        }
    }

    @Test
    void compressionLevelIsApplied() throws Exception {
        byte[] input = compressibleText(100 * KB, 3);

        storage.setCompressionLevel(Deflater.NO_COMPRESSION);
        storage.save(1L, new ByteArrayInputStream(input));

        assertTrue(originalStorage.size(1L) > input.length);
    }

    @Test
    void anAlreadyCompressedFileIsStoredWithoutCompressing() throws Exception {
        byte[] input = startsIncompressible(64 * KB, MB);

        storage.save(1L, new ByteArrayInputStream(input));
        storage.stage(2L, new ByteArrayInputStream(input)).commit();

        assertTrue(originalStorage.size(1L) > input.length, "compressed to " + originalStorage.size(1L));
        assertTrue(originalStorage.size(2L) > input.length, "compressed to " + originalStorage.size(2L));
        try (InputStream in = storage.readAsStream(1L)) {
            assertArrayEquals(input, in.readAllBytes());
        }
    }

    @Test
    void skippingIncompressibleFilesCanBeTurnedOff() throws Exception {
        byte[] input = startsIncompressible(64 * KB, MB);

        storage.setSkipIncompressible(false);
        storage.save(1L, new ByteArrayInputStream(input));

        assertTrue(originalStorage.size(1L) < input.length / 2, "compressed to " + originalStorage.size(1L));
    }

    @Test
    void theSizeIsKeptInTheFilesizeStorage() throws Exception {
        storage.save(1L, bytes("12345"));

        // The format earlier versions wrote and read.
        assertEquals("5", text(filesizeStorage.readAsStream(1L)));

        filesizeStorage.save(1L, bytes("777"));
        assertEquals(777L, storage.size(1L), "size() must not decompress the file when the size is known");
    }

    @Test
    void aStagedFileKeepsItsSizeWhenItIsCommitted() throws Exception {
        storage.save(1L, bytes("12345"));
        StagedSave staged = storage.stage(1L, bytes("12"));

        assertEquals(5L, storage.size(1L));

        staged.commit();

        assertEquals("2", text(filesizeStorage.readAsStream(1L)));
        assertEquals(2L, storage.size(1L));
    }

    @Test
    void aMissingSizeIsComputedAndKept() throws Exception {
        storage.save(1L, bytes("12345"));
        filesizeStorage.delete(1L);

        assertEquals(5L, storage.size(1L));
        assertEquals("5", text(filesizeStorage.readAsStream(1L)));
    }

    @Test
    void aDamagedSizeIsComputedAgain() throws Exception {
        storage.save(1L, bytes("12345"));
        filesizeStorage.save(1L, bytes("garbage"));

        assertEquals(5L, storage.size(1L));
        assertEquals("5", text(filesizeStorage.readAsStream(1L)));
    }

    @Test
    void aSlowSaveDoesNotKeepItsSizeOverANewerSave() throws Exception {
        SlowSizes sizes = new SlowSizes("5");
        storage.setFilesizeStorage(sizes);

        // The first save stalls while it keeps its size, after the file itself is saved.
        Future<?> slowSave = inBackground(() -> storage.save(1L, bytes("12345")));
        sizes.stalled.await();
        Future<?> newerSave = inBackground(() -> storage.save(1L, bytes("12")));
        sizes.waitFor(newerSave);
        slowSave.get();
        newerSave.get();

        assertEquals("12", text(storage.readAsStream(1L)));
        assertEquals(2L, storage.size(1L));
    }

    @Test
    void aSizeFoundBeforeASaveIsNotKeptOverTheNewSize() throws Exception {
        storage.save(1L, bytes("12345"));
        filesizeStorage.delete(1L);
        SlowSizes sizes = new SlowSizes("5");
        storage.setFilesizeStorage(sizes);

        // size() decompresses the old version and stalls while it keeps its size.
        Future<?> size = inBackground(() -> storage.size(1L));
        sizes.stalled.await();
        Future<?> save = inBackground(() -> storage.save(1L, bytes("12")));
        sizes.waitFor(save);
        size.get();
        save.get();

        assertEquals(2L, storage.size(1L));
    }

    /**
     * The process may die between storing the file and keeping its size: the size of the previous version must not
     * outlive it.
     */
    @Test
    void aSaveCutOffAfterTheFileIsStoredLeavesNoStaleSize() throws Exception {
        DyingStorage original = new DyingStorage();
        storage.setOriginalStorage(original);
        storage.save(1L, bytes("12345"));

        original.dieAfterSave = true;
        assertThrows(ProcessDeath.class, () -> storage.save(1L, bytes("12")));

        assertRestartedSizeIs(2L, original);
    }

    @Test
    void aWriteCutOffAfterTheFileIsStoredLeavesNoStaleSize() throws Exception {
        DyingStorage original = new DyingStorage();
        storage.setOriginalStorage(original);
        storage.write(1L, out -> out.write("12345".getBytes(StandardCharsets.UTF_8)));
        assertEquals("5", text(filesizeStorage.readAsStream(1L)), "write() keeps the size");

        original.dieAfterSave = true;
        assertThrows(ProcessDeath.class, () -> storage.write(1L, out -> out.write("12".getBytes(StandardCharsets.UTF_8))));

        assertRestartedSizeIs(2L, original);
    }

    @Test
    void aCommitCutOffAfterTheFileIsStoredLeavesNoStaleSize() throws Exception {
        DyingStorage original = new DyingStorage();
        storage.setOriginalStorage(original);
        storage.save(1L, bytes("12345"));
        StagedSave staged = storage.stage(1L, bytes("12"));

        original.dieAfterSave = true;
        assertThrows(ProcessDeath.class, staged::commit);

        assertRestartedSizeIs(2L, original);
    }

    private void assertRestartedSizeIs(long size, DyingStorage original) throws Exception {
        GzipProxyStorage restarted = new GzipProxyStorage();
        restarted.setOriginalStorage(original);
        restarted.setFilesizeStorage(filesizeStorage);
        assertEquals("12", text(restarted.readAsStream(1L)));
        assertEquals(size, restarted.size(1L));
    }

    private static final class ProcessDeath extends Error {
    }

    /**
     * Stores the file and then, when told to, dies like a killed process: no code after the commit runs. Its save()
     * and write() commit a staged file too.
     */
    private static final class DyingStorage extends StorageWithoutTails {

        volatile boolean dieAfterSave;

        @Override
        public StagedSave stage(Long id, InputStream in) throws StorageException {
            StagedSave staged = super.stage(id, in);
            return new StagedSave() {
                @Override
                public SaveResult getResult() {
                    return staged.getResult();
                }

                @Override
                public void commit() throws StorageException {
                    staged.commit();
                    if (dieAfterSave) {
                        throw new ProcessDeath();
                    }
                }

                @Override
                public void discard() {
                    staged.discard();
                }
            };
        }
    }

    private static Future<?> inBackground(Callable<?> task) {
        CompletableFuture<Object> future = new CompletableFuture<>();
        Thread thread = new Thread(() -> {
            try {
                future.complete(task.call());
            } catch (Throwable e) {
                future.completeExceptionally(e);
            }
        });
        thread.setDaemon(true);
        thread.start();
        return future;
    }

    /**
     * A filesize storage that stalls on saving one size until another operation finishes, or for half a second
     * if that operation waits for the stalled one.
     */
    private static final class SlowSizes extends MemoryStorage {

        private final String slowSize;
        final CountDownLatch stalled = new CountDownLatch(1);
        private volatile Future<?> other;

        SlowSizes(String slowSize) {
            this.slowSize = slowSize;
        }

        void waitFor(Future<?> other) {
            this.other = other;
        }

        @Override
        public SaveResult save(Long id, InputStream in) throws StorageException {
            byte[] value;
            try (in) {
                value = in.readAllBytes();
            } catch (IOException e) {
                throw new StorageException(e, id);
            }
            if (new String(value, StandardCharsets.US_ASCII).equals(slowSize) && stalled.getCount() > 0) {
                stalled.countDown();
                long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(500);
                while (System.nanoTime() < deadline && (other == null || !other.isDone())) {
                    Thread.onSpinWait();
                }
            }
            return super.save(id, new ByteArrayInputStream(value));
        }
    }

    @Test
    void invalidSettingsAreRejected() {
        assertThrows(IllegalArgumentException.class, () -> storage.setCompressionLevel(42));
        assertThrows(IllegalArgumentException.class, () -> storage.setBufferSize(0));
    }

    @Test
    void theSettingsAreKept() {
        GzipProxyStorage storage = new GzipProxyStorage();
        assertEquals(64 * KB, storage.getBufferSize());
        assertEquals(Deflater.DEFAULT_COMPRESSION, storage.getCompressionLevel());
        assertTrue(storage.isSkipIncompressible());

        storage.setOriginalStorage(originalStorage);
        storage.setFilesizeStorage(filesizeStorage);
        storage.setBufferSize(1);
        storage.setCompressionLevel(Deflater.BEST_COMPRESSION);
        storage.setSkipIncompressible(false);

        assertSame(originalStorage, storage.getOriginalStorage());
        assertSame(filesizeStorage, storage.getFilesizeStorage());
        assertEquals(1, storage.getBufferSize());
        assertEquals(Deflater.BEST_COMPRESSION, storage.getCompressionLevel());
        assertFalse(storage.isSkipIncompressible());
    }

    @Test
    void theCompressionLevelsAreFromMinusOneToNine() {
        storage.setCompressionLevel(Deflater.DEFAULT_COMPRESSION);
        storage.setCompressionLevel(Deflater.BEST_COMPRESSION);

        assertEquals("The compression level must be from -1 to 9: -2",
                assertThrows(IllegalArgumentException.class, () -> storage.setCompressionLevel(-2)).getMessage());
        assertEquals("The compression level must be from -1 to 9: 10",
                assertThrows(IllegalArgumentException.class, () -> storage.setCompressionLevel(10)).getMessage());
        assertEquals(Deflater.BEST_COMPRESSION, storage.getCompressionLevel());
    }

    @Test
    void aBufferOfOneByteWorks() throws Exception {
        storage.setBufferSize(1);

        storage.save(1L, bytes("12345"));
        storage.write(2L, out -> out.write("123".getBytes(StandardCharsets.UTF_8)));
        filesizeStorage.delete(1L);

        assertEquals("12345", text(storage.readAsStream(1L)));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        storage.read(2L, out);
        assertEquals("123", out.toString(StandardCharsets.UTF_8));
        assertEquals(5L, storage.size(1L));
    }

    @Test
    void initNeedsTheOriginalStorage() {
        GzipProxyStorage storage = new GzipProxyStorage();

        assertThrows(IllegalStateException.class, storage::init);

        storage.setOriginalStorage(originalStorage);
        storage.init();
    }

    @Test
    void theStatisticsAndTheRebuildAreThoseOfTheOriginalStorage() throws Exception {
        int[] rebuilds = {0};
        storage.setOriginalStorage(new MemoryStorage() {
            @Override
            public void rebuild() {
                rebuilds[0]++;
            }
        });

        storage.rebuild();

        assertEquals(1, rebuilds[0]);
        assertSame(storage.getOriginalStorage().getStorageInfo(), storage.getStorageInfo());
    }

    @Test
    void writeAppliesTheCompressionLevel() throws Exception {
        byte[] input = compressibleText(100 * KB, 4);

        storage.setCompressionLevel(Deflater.NO_COMPRESSION);
        storage.write(1L, out -> out.write(input));

        assertTrue(originalStorage.size(1L) > input.length, "compressed to " + originalStorage.size(1L));
        assertArrayEquals(input, storage.readAsStream(1L).readAllBytes());
    }

    /**
     * The native memory of the deflater is freed as soon as a write fails, not when the collector gets to it: the
     * stream the writer was given can't compress any more.
     */
    @Test
    void aFailedWriteFreesItsDeflaterAtOnce() {
        OutputStream[] given = new OutputStream[1];

        assertThrows(StorageException.class, () -> storage.write(1L, out -> {
            given[0] = out;
            throw new IOException("the generator failed");
        }));

        assertThrows(RuntimeException.class, () -> given[0].write(compressibleText(KB, 5)));
    }

    /**
     * A filesize storage of another process, opened read-only: the size is found, used and not kept.
     */
    @Test
    void aReadOnlyFilesizeStorageIsReadButNotWritten() throws Exception {
        storage.save(1L, bytes("12345"));
        filesizeStorage.delete(1L);
        storage.setFilesizeStorage(new MemoryStorage() {
            @Override
            public SaveResult save(Long id, InputStream in) {
                throw new UnsupportedOperationException("read-only");
            }
        });

        try (MemoryLogger log = MemoryLogger.capture()) {
            assertEquals(5L, storage.size(1L));

            assertEquals(1, log.getEntries().size(), log.getMessages().toString());
            LogEntry entry = log.getEntries().get(0);
            assertEquals(LogEntry.LogEntryLevel.DEBUG, entry.getLevel());
            assertEquals(GzipProxyStorage.class, entry.getSourceClass());
            assertEquals("The filesize storage is read-only, the size of 1 is not kept", entry.getFormattedMessage());
        }
        assertFalse(storage.getFilesizeStorage().isExists(1L));
    }

    /**
     * A size the filesize storage failed to save may be there in part; it is deleted, so it is found from the file
     * again rather than read wrong.
     */
    @Test
    void aSizeThatFailedToSaveIsDeleted() throws Exception {
        storage.setFilesizeStorage(new MemoryStorage() {
            @Override
            public SaveResult save(Long id, InputStream in) throws StorageException {
                try (in) {
                    super.save(id, new ByteArrayInputStream(in.readNBytes(1)));
                } catch (IOException e) {
                    throw new StorageException(e, id);
                }
                throw new StorageException("disk full", id);
            }
        });

        storage.save(1L, bytes("12345678901"));

        assertFalse(storage.getFilesizeStorage().isExists(1L), "no size \"1\"");
        assertEquals(11L, storage.size(1L));
    }

    @Test
    void aSizeThatCanBeNeitherSavedNorDeletedFailsTheSave() {
        StorageException deleteFailure = new StorageException("read-only file system", 1L);
        storage.setFilesizeStorage(new MemoryStorage() {
            @Override
            public SaveResult save(Long id, InputStream in) throws StorageException {
                throw new StorageException("disk full", id);
            }

            @Override
            public void delete(Long id) throws StorageException {
                if (originalStorage.isExists(id)) {
                    throw deleteFailure;
                }
            }
        });

        StorageException e = assertThrows(StorageException.class, () -> storage.save(1L, bytes("12345")));

        assertEquals(1L, e.getFileId());
        Throwable sizeFailure = e.getCause();
        assertEquals("Can't save filesize", sizeFailure.getMessage());
        assertEquals("disk full", sizeFailure.getCause().getMessage());
        assertSame(deleteFailure, sizeFailure.getCause().getSuppressed()[0]);
    }

    @Test
    void aSizeThatCanNotBeReadFailsSize() throws Exception {
        storage.save(1L, bytes("12345"));
        IOException failure = new IOException("bad sector");
        storage.setFilesizeStorage(new MemoryStorage() {
            @Override
            public boolean isExists(Long id) {
                return true;
            }

            @Override
            public InputStream readAsStream(Long id) {
                return new InputStream() {
                    @Override
                    public int read() throws IOException {
                        throw failure;
                    }
                };
            }
        });

        StorageException e = assertThrows(StorageException.class, () -> storage.size(1L));

        assertEquals("Can't read filesize", e.getMessage());
        assertSame(failure, e.getCause());
    }

    /**
     * Unlike a failure to read, which may pass, a damaged size stays damaged until it is saved again.
     */
    @Test
    void aDamagedSizeIsFoundFromTheFile() throws Exception {
        storage.save(1L, bytes("12345"));
        MemoryStorage damaged = new MemoryStorage() {
            @Override
            public InputStream readAsStream(Long id) throws StorageException {
                InputStream in = super.readAsStream(id);
                if (size(id) == 7L) {
                    throw new StorageFileDamagedException(id);
                }
                return in;
            }
        };
        damaged.save(1L, bytes("damaged"));
        storage.setFilesizeStorage(damaged);

        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            assertEquals(5L, storage.size(1L));
            entries = memory.getEntries(GzipProxyStorage.class);
        }

        assertEquals("5", text(damaged.readAsStream(1L)), "the size is kept again");
        for (LogEntry entry : entries) {
            assertEquals(LogEntry.LogEntryLevel.WARN, entry.getLevel());
            assertEquals("The size kept for the file 1 is damaged: it is found from the file again",
                    entry.getFormattedMessage());
        }
        assertFalse(entries.isEmpty());
    }

    @Test
    void deleteRemovesTheSize() throws Exception {
        storage.save(1L, bytes("12345"));

        storage.delete(1L);

        assertFalse(filesizeStorage.isExists(1L));
    }

    @Test
    void failedSaveKeepsThePreviousVersion(@TempDir Path dir) throws Exception {
        FileStorage files = new FileStorage();
        files.setRootDirectory(dir.toString());
        files.init();
        storage.setOriginalStorage(files);
        storage.save(1L, bytes("version 1"));

        assertThrows(StorageException.class, () -> storage.save(1L, new BrokenInputStream(100 * KB)));

        assertEquals("version 1", text(storage.readAsStream(1L)));
        assertEquals(9L, storage.size(1L));
    }

    @Test
    void readingAFileThatIsNotAGzipFails() throws Exception {
        originalStorage.save(1L, bytes("plain text"));

        StorageException e = assertThrows(StorageException.class, () -> storage.readAsStream(1L));

        assertEquals(1L, e.getFileId());
        assertFalse(e instanceof StorageFileNotFoundException, "the file exists: " + e);
    }

    /**
     * size() of a missing file is 0, also when the file goes away while size() looks for it.
     */
    @Test
    void theSizeOfAFileDeletedMeanwhileIsZero() throws Exception {
        MemoryStorage vanishing = new StorageWithoutTails() {
            @Override
            public boolean isExists(Long id) {
                return true;
            }
        };
        storage.setOriginalStorage(vanishing);

        assertEquals(0L, storage.size(1L));

        storage.setFilesizeStorage(null);
        assertEquals(0L, storage.size(1L));
    }

    /**
     * A file deleted after size() saw it and before it took the lock of the id has no size, and none is kept.
     */
    @Test
    void theSizeOfAFileDeletedBeforeTheLockIsZero() throws Exception {
        storage.save(1L, bytes("12345"));
        filesizeStorage.delete(1L);
        storage.setOriginalStorage(new StorageWithoutTails() {
            private int checks;

            @Override
            public boolean isExists(Long id) {
                return checks++ == 0;
            }
        });

        assertEquals(0L, storage.size(1L));
        assertFalse(filesizeStorage.isExists(1L));
    }

    /**
     * A size kept by a save after size() looked for it and before it took the lock of the id is the size.
     */
    @Test
    void aSizeKeptBeforeTheLockIsUsed() throws Exception {
        storage.save(1L, bytes("12345"));
        storage.setFilesizeStorage(new MemoryStorage() {
            private int checks;

            {
                save(1L, bytes("777"));
            }

            @Override
            public boolean isExists(Long id) {
                return checks++ > 0;
            }
        });

        assertEquals(777L, storage.size(1L));
    }

    /**
     * A save deletes the kept size before it replaces the file: a size() that finds the size gone meanwhile finds
     * it from the file, which exists.
     */
    @Test
    void aSizeDeletedMeanwhileIsFoundFromTheFile() throws Exception {
        storage.save(1L, bytes("12345"));
        storage.setFilesizeStorage(new MemoryStorage() {
            @Override
            public boolean isExists(Long id) {
                return true;
            }
        });

        assertEquals(5L, storage.size(1L));
    }
}
