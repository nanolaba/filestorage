package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.encrypted.EncryptedProxyStorage;
import com.nanolaba.filestorage.plain.FileStorage;
import com.nanolaba.filestorage.plain.PackStorage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.nio.file.Path;
import java.util.Base64;

import static com.nanolaba.filestorage.TestStreams.MB;
import static com.nanolaba.filestorage.TestStreams.compressibleText;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The files are compressed, then encrypted, and packed if they are small then: larger ones are plain files.
 */
class GzipOverPackStorageTest extends AbstractStorageTest<GzipProxyStorage> {

    private PackStorage pack;
    private FileStorage large;

    @Override
    protected GzipProxyStorage createStorage(Path dir) throws Exception {
        large = new FileStorage();
        large.setRootDirectory(dir.resolve("large").toString());
        large.setSyncOnSave(false);
        large.init();
        pack = new PackStorage();
        pack.setRootDirectory(dir.resolve("pack").toString());
        pack.setSyncOnSave(false);
        pack.setMaxPackedSize(100_000);
        pack.setLargeStorage(large);
        pack.init();
        EncryptedProxyStorage encrypted = new EncryptedProxyStorage();
        encrypted.setOriginalStorage(pack);
        encrypted.setKey(Base64.getEncoder().encodeToString(new byte[32]));
        encrypted.init();
        GzipProxyStorage storage = new GzipProxyStorage();
        storage.setOriginalStorage(encrypted);
        storage.init();
        return storage;
    }

    @AfterEach
    void closePack() {
        pack.close();
    }

    @Override
    protected boolean tracksStatistics() {
        return false;
    }

    @Override
    protected boolean readsTails() {
        return false;
    }

    @Test
    void theCompressedSizeDecidesWhereAFileIs() throws Exception {
        storage.save(1L, new ByteArrayInputStream(compressibleText(MB / 4, 1)));
        storage.save(2L, new ByteArrayInputStream(compressibleText(4 * MB, 2)));

        assertFalse(large.isExists(1L));
        assertTrue(large.isExists(2L));
        assertEquals(MB / 4, storage.size(1L));
        assertEquals(4 * MB, storage.size(2L));
    }
}
