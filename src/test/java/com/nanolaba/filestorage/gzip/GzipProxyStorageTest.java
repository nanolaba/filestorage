package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.TestStreams.BrokenInputStream;
import com.nanolaba.filestorage.memory.MemoryStorage;
import com.nanolaba.filestorage.plain.FileStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class GzipProxyStorageTest {

    private final MemoryStorage originalStorage = new MemoryStorage();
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

        GzipProxyStorage restarted = new GzipProxyStorage();
        restarted.setOriginalStorage(original);
        restarted.setFilesizeStorage(filesizeStorage);
        assertEquals("12", text(restarted.readAsStream(1L)));
        assertEquals(2L, restarted.size(1L));
    }

    private static final class ProcessDeath extends Error {
    }

    /**
     * Stores the file and then, when told to, dies like a killed process: no code after the save runs.
     */
    private static final class DyingStorage extends MemoryStorage {

        volatile boolean dieAfterSave;

        @Override
        public SaveResult save(Long id, InputStream in) throws StorageException {
            SaveResult result = super.save(id, in);
            if (dieAfterSave) {
                throw new ProcessDeath();
            }
            return result;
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
        MemoryStorage vanishing = new MemoryStorage() {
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
