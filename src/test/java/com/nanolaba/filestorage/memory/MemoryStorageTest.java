package com.nanolaba.filestorage.memory;

import com.nanolaba.filestorage.AbstractStorageTest;

import java.nio.file.Path;

public class MemoryStorageTest extends AbstractStorageTest<MemoryStorage> {

    @Override
    protected MemoryStorage createStorage(Path dir) {
        return new MemoryStorage();
    }

    @Override
    protected long maxFileSize() {
        return Integer.MAX_VALUE - 8;
    }
}
