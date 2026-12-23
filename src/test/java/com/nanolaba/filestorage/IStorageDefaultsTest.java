package com.nanolaba.filestorage;

import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What an {@link IStorage} implemented outside this library gets from the default methods, and the small value
 * classes of the API.
 */
class IStorageDefaultsTest {

    /**
     * Implements only the methods every storage had before {@code stage}, {@code write} and {@code forEachId}.
     */
    private static final class OldStorage implements IStorage {

        @Override
        public void rebuild() {
        }

        @Override
        public SaveResult save(Long id, InputStream in) {
            return new SaveResult(0);
        }

        @Override
        public void read(Long id, OutputStream out) {
        }

        @Override
        public InputStream readAsStream(Long id) {
            return InputStream.nullInputStream();
        }

        @Override
        public void delete(Long id) {
        }

        @Override
        public long size(Long id) {
            return 0;
        }

        @Override
        public boolean isExists(Long id) {
            return false;
        }

        @Override
        public IStorageInfo getStorageInfo() {
            return null;
        }
    }

    @Test
    void stagingIsUnsupportedButStillClosesTheInput() {
        boolean[] closed = {false};
        InputStream in = new ByteArrayInputStream(new byte[3]) {
            @Override
            public void close() {
                closed[0] = true;
            }
        };

        UnsupportedOperationException e = assertThrows(UnsupportedOperationException.class,
                () -> new OldStorage().stage(1L, in));

        assertTrue(closed[0]);
        assertEquals(OldStorage.class.getName() + " can't stage a file", e.getMessage());
    }

    @Test
    void anInputThatFailsToCloseStillGivesUnsupported() {
        InputStream in = new InputStream() {
            @Override
            public int read() {
                return -1;
            }

            @Override
            public void close() throws IOException {
                throw new IOException("can't close");
            }
        };

        assertThrows(UnsupportedOperationException.class, () -> new OldStorage().stage(1L, in));
    }

    @Test
    void writingListingAndReadingTheEndAreUnsupported() {
        OldStorage storage = new OldStorage();

        assertEquals(OldStorage.class.getName() + " can't save from a writer",
                assertThrows(UnsupportedOperationException.class, () -> storage.write(1L, out -> {
                })).getMessage());
        assertEquals(OldStorage.class.getName() + " can't list its files",
                assertThrows(UnsupportedOperationException.class, () -> storage.forEachId(id -> {
                })).getMessage());
        assertEquals(OldStorage.class.getName() + " can't read the end of a file",
                assertThrows(UnsupportedOperationException.class, () -> storage.readTail(1L, 4)).getMessage());
    }

    @Test
    void closingAStagedSaveDiscardsIt() {
        int[] discards = {0};
        StagedSave staged = new StagedSave() {
            @Override
            public SaveResult getResult() {
                return null;
            }

            @Override
            public void commit() {
            }

            @Override
            public void discard() {
                discards[0]++;
            }
        };

        staged.close();

        assertEquals(1, discards[0]);
    }

    @Test
    void aSaveResultKeepsTheCountAndTheHash() {
        SaveResult result = new SaveResult(5, "abc");
        assertEquals(5L, result.getBytesSaved());
        assertEquals("abc", result.getSha256());

        SaveResult withoutHash = new SaveResult(7);
        assertEquals(7L, withoutHash.getBytesSaved());
        assertNull(withoutHash.getSha256());
    }

    @Test
    void storageExceptionsKeepTheIdOfTheFile() {
        IOException cause = new IOException("disk");

        assertNull(new StorageException().getFileId());
        assertEquals(1L, new StorageException("message", 1L).getFileId());
        StorageException withCause = new StorageException("message", cause, 2L);
        assertEquals(2L, withCause.getFileId());
        assertSame(cause, withCause.getCause());
        StorageException onlyCause = new StorageException(cause, 3L);
        assertEquals(3L, onlyCause.getFileId());
        assertSame(cause, onlyCause.getCause());

        StorageFileNotFoundException notFound = new StorageFileNotFoundException(4L);
        assertEquals(4L, notFound.getFileId());
        assertEquals("The file for id '4' does not exist", notFound.getMessage());
    }
}
