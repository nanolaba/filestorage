package com.nanolaba.filestorage.util;

import com.nanolaba.filestorage.gzip.GzipProxyStorage;
import com.nanolaba.filestorage.plain.FileStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import java.util.zip.Deflater;

import static com.nanolaba.filestorage.TestStreams.compressibleText;
import static com.nanolaba.filestorage.TestStreams.startsIncompressible;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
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
        converter.startConversion();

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
        converter.startConversion();

        assertTrue(Files.size(root.resolve("1.gz")) > text.length);
    }

    @Test
    void anAlreadyCompressedFileIsStoredWithoutCompressing() throws Exception {
        byte[] input = startsIncompressible(64 * 1024, 1024 * 1024);
        fileStorage("dt").save(1L, new ByteArrayInputStream(input));

        PlainToGzipConverter converter = new PlainToGzipConverter();
        converter.setRootFolder(root.toString());
        converter.startConversion();

        assertTrue(Files.size(root.resolve("1.gz")) > input.length);
    }

    /**
     * The converter runs on a storage nothing writes to; if a save slips in anyway, its file must not be deleted.
     */
    @Test
    void aFileChangedWhileItIsConvertedIsKept() throws Exception {
        fileStorage("dt").save(1L, new ByteArrayInputStream(compressibleText(10_000, 1)));
        PlainToGzipConverter converter = new PlainToGzipConverter() {
            @Override
            protected File createNewFile(File file) {
                try {
                    // A save replaces the file after the converter has looked at it.
                    Files.writeString(file.toPath(), "the newer version");
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
                return super.createNewFile(file);
            }
        };
        converter.setRootFolder(root.toString());

        IOException e = assertThrows(IOException.class, converter::startConversion);

        assertTrue(e.getMessage().contains("changed"), e.getMessage());
        assertEquals("the newer version", Files.readString(root.resolve("1.dt")));
    }

    @Test
    void onlyTheConvertedFilesAreLeft() throws Exception {
        FileStorage oldStorage = fileStorage("dt");
        oldStorage.save(1L, new ByteArrayInputStream(compressibleText(10_000, 1)));
        oldStorage.save(1234L, new ByteArrayInputStream(compressibleText(10_000, 2)));

        PlainToGzipConverter converter = new PlainToGzipConverter();
        converter.setRootFolder(root.toString());
        converter.startConversion();

        try (Stream<Path> files = Files.walk(root)) {
            assertEquals(List.of("1.gz", "123/4.gz", "storage.properties"), files.filter(Files::isRegularFile)
                    .map(p -> root.relativize(p).toString().replace('\\', '/')).sorted().collect(Collectors.toList()));
        }
    }

    /**
     * The statistics of a storage date each file by its modification time, so a converted file keeps it.
     */
    @Test
    void convertedFilesKeepTheirModificationTime() throws Exception {
        fileStorage("dt").save(1L, new ByteArrayInputStream(compressibleText(10_000, 1)));
        FileTime modified = FileTime.from(Instant.parse("2020-05-01T10:00:00Z"));
        Files.setLastModifiedTime(root.resolve("1.dt"), modified);

        PlainToGzipConverter converter = new PlainToGzipConverter();
        converter.setRootFolder(root.toString());
        converter.startConversion();

        assertEquals(modified, Files.getLastModifiedTime(root.resolve("1.gz")));
    }

    private FileStorage fileStorage(String extension) throws Exception {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(root.toString());
        storage.setDatafileExtension(extension);
        storage.init();
        return storage;
    }
}
