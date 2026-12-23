package com.nanolaba.filestorage.util;

import com.nanolaba.filestorage.TestStreams.PseudoRandomInputStream;
import com.nanolaba.filestorage.gzip.GzipProxyStorage;
import com.nanolaba.filestorage.plain.FileStorage;
import com.nanolaba.filestorage.plain.StorageLayout;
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
import java.util.ArrayList;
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
import static org.junit.jupiter.api.Assertions.fail;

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
     * The size of a converted file is found at its end, however large it is: reading it whole is refused here.
     */
    @Test
    void theSizeOfALargeConvertedFileIsFoundAtItsEnd() throws Exception {
        fileStorage("dt").save(1L, new PseudoRandomInputStream(4_200_000, 1));

        PlainToGzipConverter converter = new PlainToGzipConverter();
        converter.setRootFolder(root.toString());
        converter.startConversion();

        FileStorage files = new FileStorage() {
            @Override
            public InputStream readAsStream(Long id) {
                throw new AssertionError("size() must not read the whole file");
            }
        };
        files.setRootDirectory(root.toString());
        files.setDatafileExtension("gz");
        files.init();
        GzipProxyStorage storage = new GzipProxyStorage();
        storage.setOriginalStorage(files);
        assertEquals(4_200_000L, storage.size(1L));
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

    /**
     * After a power loss the original may be the only copy: each converted file is on the disk before it is deleted.
     */
    @Test
    void eachConvertedFileIsSyncedBeforeTheOriginalIsDeleted() throws Exception {
        FileStorage oldStorage = fileStorage("dt");
        oldStorage.save(1L, new ByteArrayInputStream(compressibleText(10_000, 1)));
        oldStorage.save(1234L, new ByteArrayInputStream(compressibleText(10_000, 2)));
        PlainToGzipConverter converter = converter();
        List<Long> originalsAtSync = new ArrayList<>();
        converter.sync = file -> {
            assertTrue(file.valid(), "the file is still open");
            originalsAtSync.add(Stream.of("1.dt", "123/4.dt").filter(name -> Files.exists(root.resolve(name)))
                    .count());
        };

        converter.startConversion();

        assertEquals(2, originalsAtSync.size(), "one sync for each file");
        assertEquals(2L, originalsAtSync.get(0), "the first original is there at its sync");
    }

    @Test
    void aFileThatCanNotBeDeletedIsTriedAgainForAboutTenSeconds() throws Exception {
        Path undeletable = Files.createDirectories(root.resolve("dir"));
        Files.writeString(undeletable.resolve("child"), "a directory with a file in it can't be deleted");
        PlainToGzipConverter converter = converter();
        List<Long> pauses = new ArrayList<>();
        converter.pause = millis -> {
            pauses.add(millis);
            assertTrue(pauses.size() < 2000, "endless");
        };

        assertFalse(converter.deleteOldFile(undeletable.toFile()));

        assertEquals(999, pauses.size());
        assertEquals(List.of(10L), pauses.stream().distinct().collect(Collectors.toList()));
    }

    @Test
    void aFileIsDeletedOnceItCanBe() throws Exception {
        Path dir = Files.createDirectories(root.resolve("dir"));
        Path child = Files.writeString(dir.resolve("child"), "held for a while");
        PlainToGzipConverter converter = converter();
        int[] pauses = {0};
        converter.pause = millis -> {
            if (++pauses[0] == 2) {
                try {
                    Files.delete(child);
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            }
        };

        assertTrue(converter.deleteOldFile(dir.toFile()));

        assertEquals(2, pauses[0]);
        assertFalse(Files.exists(dir));
    }

    @Test
    void aFileThatIsGoneAlreadyNeedsNoDeleting() throws Exception {
        PlainToGzipConverter converter = converter();
        converter.pause = millis -> fail("no waiting for a file that is not there");

        assertTrue(converter.deleteOldFile(root.resolve("missing.dt").toFile()));
    }

    @Test
    void anInterruptStopsTheAttempts() throws Exception {
        Path undeletable = Files.createDirectories(root.resolve("dir"));
        Files.writeString(undeletable.resolve("child"), "a directory with a file in it can't be deleted");
        PlainToGzipConverter converter = converter();
        int[] pauses = {0};
        converter.pause = millis -> {
            pauses[0]++;
            throw new InterruptedException();
        };

        try {
            assertFalse(converter.deleteOldFile(undeletable.toFile()));
            assertTrue(Thread.currentThread().isInterrupted(), "the interrupt is kept for the caller");
        } finally {
            Thread.interrupted();
        }
        assertEquals(1, pauses[0]);
    }

    @Test
    void aFileThatCanNotBeDeletedStopsTheConversion() throws Exception {
        fileStorage("dt").save(1L, new ByteArrayInputStream(compressibleText(10_000, 1)));
        PlainToGzipConverter converter = new PlainToGzipConverter() {
            @Override
            protected boolean deleteOldFile(File file) {
                return false;
            }
        };
        converter.setRootFolder(root.toString());

        IOException e = assertThrows(IOException.class, converter::startConversion);

        assertTrue(e.getMessage().startsWith("Can't delete "), e.getMessage());
        assertTrue(Files.exists(root.resolve("1.dt")));
        assertTrue(Files.exists(root.resolve("1.gz")));
    }

    /**
     * Files written by hand or by a version before 0.3.0: no storage.properties, and none is created.
     */
    @Test
    void aRootWithoutALayoutFileIsConvertedWithoutOne() throws Exception {
        Files.write(root.resolve("1.dt"), compressibleText(1000, 1));

        converter().startConversion();

        assertTrue(Files.exists(root.resolve("1.gz")));
        assertFalse(Files.exists(root.resolve("storage.properties")));
    }

    @Test
    void theLayoutOfAnotherExtensionIsLeftAsItIs() throws Exception {
        fileStorage("bin").save(1L, new ByteArrayInputStream(compressibleText(1000, 1)));

        converter().startConversion();

        assertTrue(Files.exists(root.resolve("1.bin")));
        assertEquals("bin", StorageLayout.read(root).getDatafileExtension());
    }

    @Test
    void aMissingRootHasNothingToConvert() throws Exception {
        PlainToGzipConverter converter = new PlainToGzipConverter();
        converter.setRootFolder(root.resolve("missing").toString());

        converter.startConversion();

        assertFalse(Files.exists(root.resolve("missing")));
    }

    @Test
    void theSettingsAreKept() {
        PlainToGzipConverter converter = new PlainToGzipConverter();
        assertEquals("dt", converter.getSourceFileExtension());
        assertEquals("gz", converter.getDestFileExtension());
        assertEquals(Deflater.DEFAULT_COMPRESSION, converter.getCompressionLevel());
        assertTrue(converter.isSkipIncompressible());

        converter.setRootFolder("root");
        converter.setSourceFileExtension("a");
        converter.setDestFileExtension("b");
        converter.setCompressionLevel(Deflater.BEST_SPEED);
        converter.setSkipIncompressible(false);

        assertEquals("root", converter.getRootFolder());
        assertEquals("a", converter.getSourceFileExtension());
        assertEquals("b", converter.getDestFileExtension());
        assertEquals(Deflater.BEST_SPEED, converter.getCompressionLevel());
        assertFalse(converter.isSkipIncompressible());
    }

    @Test
    @SuppressWarnings("deprecation")
    void theMisspeltNamesStillWork() throws Exception {
        PlainToGzipConverter converter = new PlainToGzipConverter();
        converter.setSourceFileExtention("a");
        converter.setDestFileExtention("b");
        assertEquals("a", converter.getSourceFileExtension());
        assertEquals("b", converter.getDestFileExtension());
        assertEquals("a", converter.getSourceFileExtention());
        assertEquals("b", converter.getDestFileExtention());

        fileStorage("dt").save(1L, new ByteArrayInputStream(compressibleText(1000, 1)));
        PlainToGzipConverter old = converter();
        old.startConvertion();
        assertTrue(Files.exists(root.resolve("1.gz")));
    }

    @Test
    void skippingIncompressibleFilesCanBeTurnedOff() throws Exception {
        byte[] input = startsIncompressible(64 * 1024, 1024 * 1024);
        fileStorage("dt").save(1L, new ByteArrayInputStream(input));

        PlainToGzipConverter converter = converter();
        converter.setSkipIncompressible(false);
        converter.startConversion();

        assertTrue(Files.size(root.resolve("1.gz")) < input.length / 2);
    }

    private PlainToGzipConverter converter() {
        PlainToGzipConverter converter = new PlainToGzipConverter();
        converter.setRootFolder(root.toString());
        return converter;
    }

    private FileStorage fileStorage(String extension) throws Exception {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(root.toString());
        storage.setDatafileExtension(extension);
        storage.init();
        return storage;
    }
}
