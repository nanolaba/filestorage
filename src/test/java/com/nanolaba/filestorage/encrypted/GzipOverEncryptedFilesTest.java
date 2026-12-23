package com.nanolaba.filestorage.encrypted;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.TestStreams;
import com.nanolaba.filestorage.fallback.FallbackStorage;
import com.nanolaba.filestorage.gzip.GzipProxyStorage;
import com.nanolaba.filestorage.plain.FileStorage;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.encrypted.EncryptedMemoryStorageTest.encrypted;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The usual setup: compressed first, since encrypted data doesn't compress, then encrypted, on the disk.
 */
class GzipOverEncryptedFilesTest extends AbstractStorageTest<GzipProxyStorage> {

    private final AtomicInteger filesRead = new AtomicInteger();

    @Override
    protected boolean tracksStatistics() {
        return false;
    }

    @Override
    protected boolean readsTails() {
        return false; // a GzipProxyStorage doesn't
    }

    @Override
    protected GzipProxyStorage createStorage(Path dir) throws Exception {
        return gzip(encrypted(files(dir)));
    }

    private static GzipProxyStorage gzip(EncryptedProxyStorage encrypted) {
        GzipProxyStorage storage = new GzipProxyStorage();
        storage.setOriginalStorage(encrypted);
        storage.init();
        return storage;
    }

    private FileStorage files(Path dir) throws Exception {
        FileStorage storage = new FileStorage() {
            @Override
            public InputStream readAsStream(Long id) throws com.nanolaba.filestorage.StorageException {
                filesRead.incrementAndGet();
                return super.readAsStream(id);
            }
        };
        storage.setRootDirectory(dir.toString());
        storage.setSyncOnSave(false); // most of the time of a save; FileStorageDurabilityTest checks it
        storage.init();
        return storage;
    }

    @Test
    void theFileIsCompressedAndUnreadableOnTheDisk() throws Exception {
        String content = "the same words again and again, ".repeat(10_000);

        storage.save(1L, bytes(content));

        byte[] stored = Files.readAllBytes(tempDir.resolve("1.dt"));
        assertTrue(stored.length < 10_000, "compressed before it was encrypted: " + stored.length);
        assertFalse(new String(stored, StandardCharsets.ISO_8859_1).contains("words"));
        assertEquals(content, text(storage.readAsStream(1L)));
    }

    /**
     * The size comes from the end of the .gz, for which the end of the file is decrypted and not all of it.
     */
    @Test
    void theSizeOfALargeFileIsFoundWithoutReadingAllOfIt() throws Exception {
        long size = 5L * TestStreams.MB;
        storage.save(1L, new TestStreams.PseudoRandomInputStream(size, 3));
        filesRead.set(0);

        assertEquals(size, storage.size(1L));

        assertEquals(1, filesRead.get(), "only for the header of the file");
    }

    /**
     * The file is read and replaced by one save: Windows doesn't replace a file that is still open.
     */
    @Test
    void aFileOnTheDiskIsEncryptedAgain() throws Exception {
        byte[] content = new TestStreams.PseudoRandomInputStream(300_000, 5).readAllBytes();
        FileStorage files = files(tempDir.resolve("own"));
        encrypted(files).save(1L, new ByteArrayInputStream(content));
        EncryptedProxyStorage storage = new EncryptedProxyStorage();
        storage.setOriginalStorage(files);
        storage.setKey(ByTheBook.OTHER_KEY);
        storage.setPreviousKeys(java.util.List.of(ByTheBook.KEY));
        storage.init();

        assertEquals(1L, storage.reencrypt());

        assertArrayEquals(content, ByTheBook.decrypt(Files.readAllBytes(tempDir.resolve("own/1.dt")),
                ByTheBook.OTHER_KEY, 1L));
        try (java.util.stream.Stream<Path> left = Files.list(tempDir.resolve("own"))) {
            assertEquals(0L, left.filter(file -> file.toString().endsWith(".tmp")).count());
        }
    }

    @Test
    void anUnencryptedStorageMovesToAnEncryptedOne() throws Exception {
        FileStorage plain = files(tempDir.resolve("plain"));
        plain.save(5L, bytes("saved before"));
        FallbackStorage moving = new FallbackStorage();
        moving.setPrimary(storage);
        moving.setPrevious(plain);
        moving.init();

        assertEquals("saved before", text(moving.readAsStream(5L)));
        assertEquals(1L, moving.migrate());

        assertFalse(plain.isExists(5L));
        assertEquals("saved before", text(storage.readAsStream(5L)));
    }

    /**
     * A reader that asks available() whether a .gz goes on, as GZIPInputStream does.
     */
    @Test
    void aGzipOfSeveralMembersIsReadToItsEnd() throws Exception {
        java.io.ByteArrayOutputStream gz = new java.io.ByteArrayOutputStream();
        // Stored without compressing, the first member ends where the first chunk does.
        byte[] first = new byte[ByTheBook.CHUNK - 33];
        writeMember(gz, first);
        assertEquals(ByTheBook.CHUNK, gz.size() + 5, "adjust the first member");
        gz.reset();
        writeMember(gz, new byte[first.length + 5]);
        assertEquals(ByTheBook.CHUNK, gz.size());
        writeMember(gz, "second".getBytes(StandardCharsets.US_ASCII));
        EncryptedProxyStorage encrypted = encrypted(files(tempDir.resolve("gz")));
        encrypted.save(1L, new ByteArrayInputStream(gz.toByteArray()));

        try (InputStream in = new java.util.zip.GZIPInputStream(encrypted.readAsStream(1L), ByTheBook.CHUNK)) {
            assertEquals(first.length + 5 + "second".length(), in.readAllBytes().length);
        }
    }

    private static void writeMember(java.io.OutputStream out, byte[] content) throws IOException {
        java.util.zip.GZIPOutputStream gzip = new java.util.zip.GZIPOutputStream(out) {
            {
                def.setLevel(java.util.zip.Deflater.NO_COMPRESSION);
            }
        };
        gzip.write(content);
        gzip.finish();
    }
}
