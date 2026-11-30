package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.memory.MemoryStorage;
import org.junit.Assert;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;

/**
 * save() compresses and stores in two threads. A failure in either of them must fail save():
 * before 0.1.7 both threads threw into nowhere, and save() reported success for a truncated
 * or missing file.
 */
public class GzipProxyStorageFailureTest {

    private static final int MB = 1024 * 1024;

    private final MemoryStorage originalStorage = new MemoryStorage();
    private final MemoryStorage filesizeStorage = new MemoryStorage();

    @Test(timeout = 30_000)
    public void brokenInputFailsSaveAndLeavesNoFile() throws Exception {
        GzipProxyStorage storage = storage(originalStorage);

        StorageException e = assertSaveFails(storage, new BrokenInputStream(MB));

        Assert.assertTrue("The input failure must be the cause: " + e, hasCause(e, "connection reset"));
        Assert.assertFalse("A truncated file must not stay in the storage", originalStorage.isExists(1L));
        Assert.assertFalse("No size for a file that was not saved", filesizeStorage.isExists(1L));
    }

    @Test(timeout = 30_000)
    public void storageFailureFailsSave() throws Exception {
        MemoryStorage failingStorage = new MemoryStorage() {
            @Override
            public SaveResult save(Long id, InputStream in) throws StorageException {
                throw new StorageException("disk full", id);
            }
        };
        GzipProxyStorage storage = storage(failingStorage);

        // Larger than the pipe buffer: the compressing thread must not hang on a pipe nobody reads.
        StorageException e = assertSaveFails(storage, new ByteArrayInputStream(new byte[4 * MB]));

        Assert.assertTrue("The storage failure must be the cause: " + e, hasCause(e, "disk full"));
        Assert.assertFalse("No size for a file that was not saved", filesizeStorage.isExists(1L));
    }

    private GzipProxyStorage storage(MemoryStorage original) {
        GzipProxyStorage storage = new GzipProxyStorage();
        storage.setOriginalStorage(original);
        storage.setFilesizeStorage(filesizeStorage);
        return storage;
    }

    private static StorageException assertSaveFails(GzipProxyStorage storage, InputStream in) {
        try {
            storage.save(1L, in);
        } catch (StorageException e) {
            return e;
        }
        throw new AssertionError("save() must fail");
    }

    private static boolean hasCause(Throwable e, String message) {
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (t.getMessage() != null && t.getMessage().contains(message)) {
                return true;
            }
        }
        return false;
    }

    /** Gives some bytes and then breaks, as an upload does when the client goes away. */
    private static class BrokenInputStream extends InputStream {

        private int left;

        BrokenInputStream(int bytesBeforeFailure) {
            this.left = bytesBeforeFailure;
        }

        @Override
        public int read() throws IOException {
            if (left-- <= 0) {
                throw new IOException("connection reset");
            }
            return 'a';
        }
    }
}
