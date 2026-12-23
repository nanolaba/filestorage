package com.nanolaba.filestorage.fallback;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.memory.MemoryStorage;

import java.nio.file.Path;

/**
 * The contract over two storages in memory.
 */
public class FallbackMemoryStorageTest extends AbstractStorageTest<FallbackStorage> {

    @Override
    protected FallbackStorage createStorage(Path dir) throws Exception {
        return fallback(new MemoryStorage(), new MemoryStorage());
    }

    @Override
    protected long maxFileSize() {
        return Integer.MAX_VALUE - 8;
    }

    static FallbackStorage fallback(IStorage primary, IStorage previous) throws Exception {
        FallbackStorage storage = new FallbackStorage();
        storage.setPrimary(primary);
        storage.setPrevious(previous);
        storage.init();
        return storage;
    }
}
