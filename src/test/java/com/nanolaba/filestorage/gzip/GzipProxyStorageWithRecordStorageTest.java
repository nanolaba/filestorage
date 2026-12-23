package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.plain.RecordStorage;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * The sizes of a storage without tails kept as records.
 */
public class GzipProxyStorageWithRecordStorageTest extends AbstractStorageTest<GzipProxyStorage> {

    private RecordStorage sizes;

    @Override
    protected boolean readsTails() {
        return false; // the end of the content is known only after decompressing all of it
    }

    @Override
    protected long maxFileSize() {
        return Integer.MAX_VALUE - 8;
    }

    @Override
    protected GzipProxyStorage createStorage(Path dir) throws Exception {
        sizes = new RecordStorage();
        sizes.setRootDirectory(dir.resolve("sizes").toString());
        sizes.init();

        GzipProxyStorage storage = new GzipProxyStorage();
        storage.setOriginalStorage(new StorageWithoutTails());
        storage.setFilesizeStorage(sizes);
        return storage;
    }

    @Test
    void aDamagedSizeIsFoundAndKeptAgain() throws Exception {
        storage.save(1L, bytes("12345"));
        assertEquals("5", text(sizes.readAsStream(1L)));
        Path file = tempDir.resolve("sizes/0.rec");
        byte[] records = Files.readAllBytes(file);
        records[33] ^= 1; // "4", were it not for the checksum
        Files.write(file, records);

        assertEquals(5L, storage.size(1L));

        assertEquals("5", text(sizes.readAsStream(1L)));
    }
}
