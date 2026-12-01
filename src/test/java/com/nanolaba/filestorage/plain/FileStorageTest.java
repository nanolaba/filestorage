package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.AbstractStorageTest;

import java.nio.file.Path;

public class FileStorageTest extends AbstractStorageTest<FileStorage> {

    @Override
    protected FileStorage createStorage(Path dir) throws Exception {
        return fileStorage(dir);
    }

    static FileStorage fileStorage(Path dir) throws Exception {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(dir.toString());
        storage.init();
        return storage;
    }
}
