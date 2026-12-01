package com.nanolaba.filestorage.util;

import com.nanolaba.filestorage.gzip.GzipProxyStorage;
import com.nanolaba.filestorage.plain.FileStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.Deflater;

import static com.nanolaba.filestorage.TestStreams.compressibleText;
import static com.nanolaba.filestorage.TestStreams.startsIncompressible;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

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

    @Test
    void compressionLevelIsApplied() throws Exception {
        byte[] text = compressibleText(10_000, 1);
        fileStorage("dt").save(1L, new ByteArrayInputStream(text));

        PlainToGzipConverter converter = new PlainToGzipConverter();
        converter.setRootFolder(root.toString());
        converter.setCompressionLevel(Deflater.NO_COMPRESSION);
        converter.startConvertion();

        assertTrue(Files.size(root.resolve("1.gz")) > text.length);
    }

    @Test
    void anAlreadyCompressedFileIsStoredWithoutCompressing() throws Exception {
        byte[] input = startsIncompressible(64 * 1024, 1024 * 1024);
        fileStorage("dt").save(1L, new ByteArrayInputStream(input));

        PlainToGzipConverter converter = new PlainToGzipConverter();
        converter.setRootFolder(root.toString());
        converter.startConvertion();

        assertTrue(Files.size(root.resolve("1.gz")) > input.length);
    }

    @Test
    void onlyTheConvertedFilesAreLeft() throws Exception {
        FileStorage oldStorage = fileStorage("dt");
        oldStorage.save(1L, new ByteArrayInputStream(compressibleText(10_000, 1)));
        oldStorage.save(1234L, new ByteArrayInputStream(compressibleText(10_000, 2)));

        PlainToGzipConverter converter = new PlainToGzipConverter();
        converter.setRootFolder(root.toString());
        converter.startConvertion();

        try (Stream<Path> files = Files.walk(root)) {
            assertEquals(List.of("1.gz", "123/4.gz", "info.properties", "storage.properties"), files.filter(Files::isRegularFile)
                    .map(p -> root.relativize(p).toString().replace('\\', '/')).sorted().collect(Collectors.toList()));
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
