package com.nanolaba.filestorage;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.InputStream;
import java.nio.file.Path;

import static com.nanolaba.filestorage.TestStreams.MB;
import static com.nanolaba.filestorage.TestStreams.PseudoRandomInputStream;
import static com.nanolaba.filestorage.TestStreams.assertSameContent;
import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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

    @BeforeEach
    void createStorage() throws Exception {
        storage = createStorage(tempDir);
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
}
