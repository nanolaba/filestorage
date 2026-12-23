package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.memory.MemoryStorage;

import java.nio.file.Path;

public class GzipProxyMemoryStorageTest extends AbstractStorageTest<GzipProxyStorage> {

    @Override
    protected boolean readsTails() {
        return false; // the end of the content is known only after decompressing all of it
    }

    @Override
    protected GzipProxyStorage createStorage(Path dir) {
        GzipProxyStorage storage = new GzipProxyStorage();
        storage.setOriginalStorage(new MemoryStorage());
        return storage;
    }

    @Override
    protected long maxFileSize() {
        // The memory storage holds the compressed bytes, and random bytes do not compress.
        return Integer.MAX_VALUE - 8;
    }
}
