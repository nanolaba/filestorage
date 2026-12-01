package com.nanolaba.filestorage.memory;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.IStorageInfo;
import org.junit.jupiter.api.Test;

import java.nio.file.Path;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static org.junit.jupiter.api.Assertions.assertEquals;

public class MemoryStorageTest extends AbstractStorageTest<MemoryStorage> {

    @Override
    protected MemoryStorage createStorage(Path dir) {
        return new MemoryStorage();
    }

    @Override
    protected long maxFileSize() {
        return Integer.MAX_VALUE - 8;
    }

    @Test
    void storageInfoCountsAReplacedFileOnce() throws Exception {
        storage.save(1L, bytes("12345"));
        storage.save(1L, bytes("12"));
        storage.save(2L, bytes("123"));

        IStorageInfo info = storage.getStorageInfo();
        assertEquals(2L, info.getFileCount());
        assertEquals(5L, info.getTotalSize());

        storage.delete(2L);

        assertEquals(1L, info.getFileCount());
        assertEquals(2L, info.getTotalSize());
    }

    @Test
    void concurrentSavesKeepTheTotalSizeExact() throws Exception {
        inParallel(2000, id -> storage.save(id % 500, bytes("123")));

        assertEquals(500L, storage.getStorageInfo().getFileCount());
        assertEquals(1500L, storage.getStorageInfo().getTotalSize());
    }
}
