package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.TestStreams.BrokenInputStream;
import com.nanolaba.filestorage.memory.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

import static com.nanolaba.filestorage.TestStreams.MB;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A failure of the input or of the original storage must fail save(): before 0.1.7 both were lost, and save()
 * reported success for a truncated or missing file.
 */
@Timeout(30)
public class GzipProxyStorageFailureTest {

    private final MemoryStorage originalStorage = new MemoryStorage();
    private final MemoryStorage filesizeStorage = new MemoryStorage();

    @Test
    void brokenInputFailsSaveAndLeavesNoFile() throws Exception {
        GzipProxyStorage storage = storage(originalStorage);

        StorageException e = assertThrows(StorageException.class, () -> storage.save(1L, new BrokenInputStream(MB)));

        assertTrue(hasCause(e, "connection reset"), "The input failure must be the cause: " + e);
        assertFalse(originalStorage.isExists(1L), "A truncated file must not stay in the storage");
        assertFalse(filesizeStorage.isExists(1L), "No size for a file that was not saved");
    }

    @Test
    void storageFailureFailsSave() throws Exception {
        MemoryStorage failingStorage = new MemoryStorage() {
            @Override
            public SaveResult save(Long id, InputStream in) throws StorageException {
                throw new StorageException("disk full", id);
            }
        };
        GzipProxyStorage storage = storage(failingStorage);

        // Larger than any buffer on the way: the compression must not hang when nobody reads its output.
        StorageException e = assertThrows(StorageException.class,
                () -> storage.save(1L, new ByteArrayInputStream(new byte[4 * MB])));

        assertTrue(hasCause(e, "disk full"), "The storage failure must be the cause: " + e);
        assertFalse(filesizeStorage.isExists(1L), "No size for a file that was not saved");
    }

    @Test
    void aNullIdClosesTheInput() {
        GzipProxyStorage storage = storage(originalStorage);
        ClosingInput in = new ClosingInput();
        ClosingInput staged = new ClosingInput();

        assertThrows(NullPointerException.class, () -> storage.save(null, in));
        assertThrows(NullPointerException.class, () -> storage.stage(null, staged));

        assertTrue(in.closed);
        assertTrue(staged.closed);
    }

    /**
     * An original storage that fails before it reads the input, let alone closes it: the input is closed anyway,
     * and a failure to close it is kept with the failure.
     */
    @Test
    void theInputIsClosedWhenTheOriginalStorageFails() {
        StorageException failure = new StorageException("disk full", 1L);
        GzipProxyStorage storage = storage(new MemoryStorage() {
            @Override
            public SaveResult save(Long id, InputStream in) throws StorageException {
                throw failure;
            }

            @Override
            public StagedSave stage(Long id, InputStream in) throws StorageException {
                throw failure;
            }
        });
        ClosingInput saved = new ClosingInput();
        ClosingInput staged = new ClosingInput();
        IOException closeFailure = new IOException("can't close");
        ClosingInput failingToClose = new ClosingInput(closeFailure);

        StorageException e = assertThrows(StorageException.class, () -> storage.save(1L, saved));
        assertSame(failure, e.getCause());
        assertEquals(1L, e.getFileId());
        e = assertThrows(StorageException.class, () -> storage.stage(1L, staged));
        assertSame(failure, e.getCause());
        assertEquals(1L, e.getFileId());
        assertThrows(StorageException.class, () -> storage.save(1L, failingToClose));

        assertTrue(saved.closed);
        assertTrue(staged.closed);
        assertTrue(failingToClose.closed);
        assertSame(closeFailure, failure.getSuppressed()[0]);
    }

    @Test
    void theInputIsClosedWhenTheOriginalStorageBreaks() {
        IllegalStateException failure = new IllegalStateException("bug");
        GzipProxyStorage storage = storage(new MemoryStorage() {
            @Override
            public SaveResult save(Long id, InputStream in) {
                throw failure;
            }

            @Override
            public StagedSave stage(Long id, InputStream in) {
                throw failure;
            }
        });
        ClosingInput saved = new ClosingInput();
        ClosingInput staged = new ClosingInput();

        assertSame(failure, assertThrows(IllegalStateException.class, () -> storage.save(1L, saved)));
        assertSame(failure, assertThrows(IllegalStateException.class, () -> storage.stage(1L, staged)));

        assertTrue(saved.closed);
        assertTrue(staged.closed);
    }

    @Test
    void aStoredFileThatIsNotAGzipIsClosedAfterTheFailure() throws Exception {
        ClosingInput stored = new ClosingInput();
        GzipProxyStorage storage = storage(new MemoryStorage() {
            @Override
            public InputStream readAsStream(Long id) {
                return stored;
            }
        });

        StorageException e = assertThrows(StorageException.class, () -> storage.readAsStream(1L));

        assertEquals("Can't read file", e.getMessage());
        assertTrue(stored.closed);
    }

    @Test
    void aDamagedGzipFailsTheRead() throws Exception {
        GzipProxyStorage storage = storage(originalStorage);
        storage.save(1L, new ByteArrayInputStream(new byte[100_000]));
        byte[] gzip = originalStorage.readAsStream(1L).readAllBytes();
        gzip[gzip.length - 1] ^= 1; // the size in the trailer
        originalStorage.save(1L, new ByteArrayInputStream(gzip));
        filesizeStorage.delete(1L);

        StorageException e = assertThrows(StorageException.class,
                () -> storage.read(1L, OutputStream.nullOutputStream()));

        assertEquals("Can't read file", e.getMessage());
        assertEquals(1L, e.getFileId());
        e = assertThrows(StorageException.class, () -> storage.size(1L));
        assertEquals("Can't read size", e.getMessage());
        assertEquals(1L, e.getFileId());
    }

    /**
     * Records whether it was closed; closing it may fail.
     */
    private static final class ClosingInput extends ByteArrayInputStream {

        private final IOException closeFailure;
        boolean closed;

        ClosingInput() {
            this(null);
        }

        ClosingInput(IOException closeFailure) {
            super(new byte[]{1, 2, 3});
            this.closeFailure = closeFailure;
        }

        @Override
        public void close() throws IOException {
            closed = true;
            if (closeFailure != null) {
                throw closeFailure;
            }
        }
    }

    private GzipProxyStorage storage(MemoryStorage original) {
        GzipProxyStorage storage = new GzipProxyStorage();
        storage.setOriginalStorage(original);
        storage.setFilesizeStorage(filesizeStorage);
        return storage;
    }

    private static boolean hasCause(Throwable e, String message) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t.getMessage() != null && t.getMessage().contains(message)) {
                return true;
            }
        }
        return false;
    }
}
