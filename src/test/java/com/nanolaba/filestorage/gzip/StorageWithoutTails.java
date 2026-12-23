package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.FileTail;
import com.nanolaba.filestorage.memory.MemoryStorage;

/**
 * An original storage that can't read the end of a file alone, as one implemented outside the library: a
 * {@link GzipProxyStorage} over it keeps the sizes in the filesize storage or decompresses.
 */
class StorageWithoutTails extends MemoryStorage {

    @Override
    public FileTail readTail(Long id, int maxBytes) {
        throw new UnsupportedOperationException("no tails");
    }
}
