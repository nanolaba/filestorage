package com.nanolaba.filestorage.util;

import com.nanolaba.filestorage.gzip.GzipProxyStorage;
import com.nanolaba.filestorage.plain.FileStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.file.Path;

import static com.nanolaba.filestorage.TestStreams.compressibleText;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

public class PlainToGzipConverterTest {

    private static final int NUMBER_OF_FILES = 200;

    @TempDir
    Path root;

    @Test
    void convertedFilesAreReadThroughGzipStorage() throws Exception {
        FileStorage oldStorage = fileStorage("dt");
        for (int i = 0; i < NUMBER_OF_FILES; ++i) {
            oldStorage.save((long) i, new ByteArrayInputStream(compressibleText(10_000, i)));
        }

        PlainToGzipConverter converter = new PlainToGzipConverter();
        converter.setRootFolder(root.toString());
        converter.startConvertion();

        for (int i = 0; i < NUMBER_OF_FILES; ++i) {
            assertFalse(oldStorage.isExists((long) i));
        }

        FileStorage newStorage = fileStorage("gz");
        newStorage.rebuild();
        GzipProxyStorage gzipStorage = new GzipProxyStorage();
        gzipStorage.setOriginalStorage(newStorage);

        for (int i = 0; i < NUMBER_OF_FILES; ++i) {
            try (InputStream in = gzipStorage.readAsStream((long) i)) {
                assertArrayEquals(compressibleText(10_000, i), in.readAllBytes());
            }
        }
    }

    private FileStorage fileStorage(String extension) throws Exception {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(root.toString());
        storage.setDatafileExtension(extension);
        storage.init();
        return storage;
    }
}
