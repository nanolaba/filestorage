package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.plain.FileStorage;

import java.nio.file.Path;

public class GzipProxyFileStorageTest extends AbstractStorageTest<GzipProxyStorage> {

    @Override
    protected boolean tracksStatistics() {
        return false; // the original FileStorage is set up without statistics, as by default
    }

    @Override
    protected boolean readsTails() {
        return false; // the end of the content is known only after decompressing all of it
    }

    @Override
    protected GzipProxyStorage createStorage(Path dir) throws Exception {
        GzipProxyStorage storage = new GzipProxyStorage();
        storage.setOriginalStorage(fileStorage(dir.resolve("data")));
        return storage;
    }

    static FileStorage fileStorage(Path dir) throws Exception {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(dir.toString());
        storage.setSyncOnSave(false); // most of the time of a save; FileStorageDurabilityTest checks it
        storage.init();
        return storage;
    }
}
