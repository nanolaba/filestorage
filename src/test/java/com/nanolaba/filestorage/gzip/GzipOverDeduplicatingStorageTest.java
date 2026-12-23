package com.nanolaba.filestorage.gzip;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.plain.DeduplicatingStorage;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.Random;

import static com.nanolaba.filestorage.TestStreams.MB;
import static com.nanolaba.filestorage.TestStreams.compressibleText;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * Equal files give equal .gz files, so their copies are found after the compression too.
 */
class GzipOverDeduplicatingStorageTest extends AbstractStorageTest<GzipProxyStorage> {

    private DeduplicatingStorage contents;

    @Override
    protected GzipProxyStorage createStorage(Path dir) throws Exception {
        contents = new DeduplicatingStorage();
        contents.setRootDirectory(dir.toString());
        contents.setSyncOnSave(false);
        contents.init();
        GzipProxyStorage storage = new GzipProxyStorage();
        storage.setOriginalStorage(contents);
        storage.init();
        return storage;
    }

    @Override
    protected boolean tracksStatistics() {
        return false;
    }

    @Override
    protected boolean readsTails() {
        return false;
    }

    /**
     * A socket gives a file in other portions than a disk does.
     */
    private static InputStream inPortions(byte[] content, int seed) {
        Random random = new Random(seed);
        return new FilterInputStream(new ByteArrayInputStream(content)) {
            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                return super.read(b, off, Math.min(len, random.nextInt(3000)));
            }
        };
    }

    @Test
    void copiesAreFoundHoweverTheirInputComes() throws Exception {
        byte[] photo = new byte[MB];
        new Random(1).nextBytes(photo);
        byte[] text = compressibleText(MB, 2);

        storage.save(1L, new ByteArrayInputStream(photo));
        storage.save(2L, inPortions(photo, 1));
        storage.save(3L, inPortions(photo, 2));
        storage.save(4L, new ByteArrayInputStream(text));
        storage.save(5L, inPortions(text, 3));

        assertEquals(5L, contents.getStorageInfo().getFileCount());
        assertEquals(2L, contents.getStorageInfo().getContentCount());
        assertArrayEquals(photo, storage.readAsStream(3L).readAllBytes());
        assertArrayEquals(text, storage.readAsStream(5L).readAllBytes());
        assertEquals(MB, storage.size(2L));
    }
}
