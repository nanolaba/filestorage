package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.plain.FileStorage;

import java.nio.file.Path;

import static com.nanolaba.filestorage.gzip.GzipProxyFileStorageTest.fileStorage;

public class GzipProxyFileStorageWithFilesizeStorageTest extends AbstractStorageTest<GzipProxyStorage> {

    protected FileStorage filesizeStorage;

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
        filesizeStorage = fileStorage(dir.resolve("sizes"));

        GzipProxyStorage storage = new GzipProxyStorage();
        storage.setOriginalStorage(fileStorage(dir.resolve("data")));
        storage.setFilesizeStorage(filesizeStorage);
        return storage;
    }
}
