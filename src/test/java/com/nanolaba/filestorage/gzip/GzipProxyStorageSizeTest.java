package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.FileTail;
import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.TestStreams.PseudoRandomInputStream;
import com.nanolaba.filestorage.memory.MemoryStorage;
import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;

import static com.nanolaba.filestorage.TestStreams.KB;
import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.compressibleText;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.gzip.GzipCompressingInputStreamTest.gunzip;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The size of the content is found at the end of the stored gzip, without decompressing it and without a filesize
 * storage.
 */
class GzipProxyStorageSizeTest {

    private final Original original = new Original();
    private final MemoryStorage filesizeStorage = new MemoryStorage();
    private final GzipProxyStorage storage = new GzipProxyStorage();

    {
        storage.setOriginalStorage(original);
    }

    /**
     * Can refuse to give a file whole, which decompressing needs.
     */
    private static final class Original extends MemoryStorage {

        boolean onlyTails;

        @Override
        public InputStream readAsStream(Long id) throws StorageException {
            if (onlyTails) {
                throw new AssertionError("size() must not read the whole file");
            }
            return super.readAsStream(id);
        }
    }

    /**
     * Saves the content in each of the ways: under the id 1 with save(), 2 with stage(), 3 with write().
     */
    private void saveInEveryWay(byte[] content) throws Exception {
        storage.save(1L, new ByteArrayInputStream(content));
        try (StagedSave staged = storage.stage(2L, new ByteArrayInputStream(content))) {
            staged.commit();
        }
        storage.write(3L, out -> out.write(content));
    }

    /**
     * Incompressible, so the stored file is as large as the content: over 4,000,000 bytes.
     */
    private static byte[] large(int seed) throws IOException {
        return new PseudoRandomInputStream(4_000_000, seed).readAllBytes();
    }

    @Test
    void theSizeOfASmallFileIsFoundAtItsEnd() throws Exception {
        saveInEveryWay(compressibleText(100 * KB, 1));
        storage.save(4L, bytes(""));

        original.onlyTails = true;

        for (long id = 1; id <= 3; id++) {
            assertEquals(100L * KB, storage.size(id), "id " + id);
        }
        assertEquals(0L, storage.size(4L));
    }

    @Test
    void theSizeOfALargeFileIsFoundAtItsEnd() throws Exception {
        byte[] content = large(1);
        saveInEveryWay(content);

        for (long id = 1; id <= 3; id++) {
            byte[] stored = original.readAsStream(id).readAllBytes();
            assertArrayEquals(GzipSize.member(content.length), end(stored, GzipSize.TAIL_LENGTH), "id " + id);
            assertArrayEquals(content, gunzip(stored), "id " + id);
        }
        original.onlyTails = true;
        for (long id = 1; id <= 3; id++) {
            assertEquals(content.length, storage.size(id), "id " + id);
        }
    }

    @Test
    void aSmallFileEndsWithTheTrailerOfItsData() throws Exception {
        saveInEveryWay(bytes("12345").readAllBytes());

        for (long id = 1; id <= 3; id++) {
            assertArrayEquals(new byte[]{5, 0, 0, 0}, end(original.readAsStream(id).readAllBytes(), 4), "id " + id);
        }
    }

    @Test
    void theSizeOfAMissingFileIsZero() throws Exception {
        assertEquals(0L, storage.size(1L));

        storage.setFilesizeStorage(filesizeStorage);
        assertEquals(0L, storage.size(1L));
        assertThrows(NullPointerException.class, () -> storage.size(null));
    }

    /**
     * Versions before 1.1 end a large file with the trailer of its data, which can't be trusted at that length.
     */
    @Test
    void theSizeOfALargeFileOfAnOlderVersionIsFoundByDecompressing() throws Exception {
        saveLargeAsAnOlderVersion(1L);
        assertEquals(4_200_000L, storage.size(1L));

        storage.setFilesizeStorage(filesizeStorage);
        assertEquals(4_200_000L, storage.size(1L));
        assertEquals("4200000", text(filesizeStorage.readAsStream(1L)), "kept, so it is decompressed once");

        original.onlyTails = true;
        assertEquals(4_200_000L, storage.size(1L));
    }

    private void saveLargeAsAnOlderVersion(long id) throws Exception {
        storage.save(id, new PseudoRandomInputStream(4_200_000, 2));
        byte[] stored = original.readAsStream(id).readAllBytes();
        original.save(id, new ByteArrayInputStream(stored, 0, stored.length - GzipSize.TAIL_LENGTH));
    }

    @Test
    void aSizeFoundAtTheEndIsNotKept() throws Exception {
        storage.setFilesizeStorage(filesizeStorage);

        saveInEveryWay(compressibleText(KB, 3));

        for (long id = 1; id <= 3; id++) {
            assertFalse(filesizeStorage.isExists(id), "id " + id);
            assertEquals(KB, storage.size(id));
            assertFalse(filesizeStorage.isExists(id), "id " + id);
        }
    }

    /**
     * An application that rolls back to an older version reads the kept sizes again: none may be of a version that
     * was replaced.
     */
    @Test
    void aSaveDeletesTheSizeKeptByAnOlderVersion() throws Exception {
        storage.setFilesizeStorage(filesizeStorage);
        for (long id = 1; id <= 3; id++) {
            filesizeStorage.save(id, bytes("777"));
        }

        saveInEveryWay(compressibleText(KB, 4));

        for (long id = 1; id <= 3; id++) {
            assertFalse(filesizeStorage.isExists(id), "id " + id);
        }
    }

    @Test
    void theSizeAtTheEndWinsOverAKeptOne() throws Exception {
        storage.setFilesizeStorage(filesizeStorage);
        storage.save(1L, bytes("12345"));
        filesizeStorage.save(1L, bytes("777"));

        assertEquals(5L, storage.size(1L));
    }

    @Test
    void overAStorageWithoutTailsTheSizesAreKept() throws Exception {
        storage.setOriginalStorage(new StorageWithoutTails());
        storage.setFilesizeStorage(filesizeStorage);

        saveInEveryWay(bytes("12345").readAllBytes());

        for (long id = 1; id <= 3; id++) {
            assertEquals("5", text(filesizeStorage.readAsStream(id)), "id " + id);
        }
    }

    /**
     * The file is saved by then: a failure to read its end back doesn't fail the save, the size is kept instead.
     */
    @Test
    void aSaveKeepsTheSizeWhenTheEndCanNotBeRead() throws Exception {
        StorageException failure = new StorageException("bad sector", 1L);
        storage.setOriginalStorage(new MemoryStorage() {
            @Override
            public FileTail readTail(Long id, int maxBytes) throws StorageException {
                throw failure;
            }
        });
        storage.setFilesizeStorage(filesizeStorage);

        try (MemoryLogger log = MemoryLogger.capture()) {
            storage.save(1L, bytes("12345"));

            assertEquals(1, log.getEntries().size(), log.getMessages().toString());
            LogEntry entry = log.getEntries().get(0);
            assertEquals(LogEntry.LogEntryLevel.DEBUG, entry.getLevel());
            assertEquals("Can't read the end of the saved file 1, its size is kept in the filesize storage",
                    entry.getFormattedMessage());
        }

        assertEquals("5", text(filesizeStorage.readAsStream(1L)));
        assertSame(failure, assertThrows(StorageException.class, () -> storage.size(1L)));
    }

    /**
     * Other tools may write a gzip of several members, whose trailer has the size of the last one only.
     */
    @Test
    void theSizeOfAGzipOfSeveralMembersIsFoundByDecompressing() throws Exception {
        byte[] first = new PseudoRandomInputStream(10 * KB, 5).readAllBytes();
        storage.save(1L, new ByteArrayInputStream(first));
        storage.save(2L, bytes("12345"));
        ByteArrayOutputStream both = new ByteArrayOutputStream();
        original.read(1L, both);
        original.read(2L, both);
        original.save(3L, new ByteArrayInputStream(both.toByteArray()));

        assertEquals(10L * KB + 5, storage.size(3L));
    }

    /**
     * The end of the content is known only after decompressing all of it.
     */
    @Test
    void aGzipStorageReadsNoTails() throws Exception {
        storage.save(1L, bytes("12345"));
        IStorage gzip = storage;

        assertEquals(GzipProxyStorage.class.getName() + " can't read the end of a file",
                assertThrows(UnsupportedOperationException.class, () -> gzip.readTail(1L, 2)).getMessage());
    }

    private static byte[] end(byte[] bytes, int length) {
        return Arrays.copyOfRange(bytes, bytes.length - length, bytes.length);
    }
}
