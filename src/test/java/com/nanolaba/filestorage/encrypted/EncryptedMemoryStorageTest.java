package com.nanolaba.filestorage.encrypted;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.memory.MemoryStorage;

import java.nio.file.Path;

class EncryptedMemoryStorageTest extends AbstractStorageTest<EncryptedProxyStorage> {

    static EncryptedProxyStorage encrypted(IStorage original) {
        EncryptedProxyStorage storage = new EncryptedProxyStorage();
        storage.setOriginalStorage(original);
        storage.setKey(ByTheBook.KEY);
        storage.init();
        return storage;
    }

    @Override
    protected EncryptedProxyStorage createStorage(Path dir) {
        return encrypted(new MemoryStorage());
    }

    @Override
    protected long maxFileSize() {
        return Integer.MAX_VALUE - 1_000_000; // a memory storage holds a file in one array
    }
}
