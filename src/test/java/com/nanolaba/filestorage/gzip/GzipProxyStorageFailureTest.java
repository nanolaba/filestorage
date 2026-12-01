package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.TestStreams.BrokenInputStream;
import com.nanolaba.filestorage.memory.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.io.ByteArrayInputStream;
import java.io.InputStream;

import static com.nanolaba.filestorage.TestStreams.MB;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
