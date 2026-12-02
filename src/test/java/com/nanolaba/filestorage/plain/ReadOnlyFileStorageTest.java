package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.TestClock;
import com.nanolaba.filestorage.gzip.GzipProxyStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReadOnlyFileStorageTest {

    @TempDir
    Path tempDir;

    private static FileStorage writable(Path root, String extension) throws Exception {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(root.toString());
        storage.setDatafileExtension(extension);
        storage.init();
        return storage;
    }

    private static ReadOnlyFileStorage readOnly(Path root, String extension) throws Exception {
        ReadOnlyFileStorage storage = new ReadOnlyFileStorage();
        storage.setRootDirectory(root.toString());
        storage.setDatafileExtension(extension);
        storage.init();
        return storage;
    }

    /**
     * Path, size and modification time of everything under the root.
     */
    private static Map<String, String> snapshot(Path root) throws Exception {
        Map<String, String> result = new TreeMap<>();
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : (Iterable<Path>) paths::iterator) {
                result.put(root.relativize(path).toString(), Files.isDirectory(path) ? "dir"
                        : Files.size(path) + "/" + Files.getLastModifiedTime(path).toMillis());
            }
        }
        return result;
    }

    private static InputStream closing(AtomicBoolean closed) {
        return new ByteArrayInputStream(new byte[]{1}) {
            @Override
            public void close() {
                closed.set(true);
            }
        };
    }

    @Test
    void everyChangeIsRefused() throws Exception {
        try (FileStorage original = writable(tempDir, "dt")) {
            original.save(1L, bytes("one"));
        }
        Map<String, String> before = snapshot(tempDir);
        try (ReadOnlyFileStorage storage = readOnly(tempDir, "dt")) {
            AtomicBoolean saveClosed = new AtomicBoolean();
            AtomicBoolean stageClosed = new AtomicBoolean();

            UnsupportedOperationException e = assertThrows(UnsupportedOperationException.class,
                    () -> storage.save(1L, closing(saveClosed)));
            assertEquals("The storage in " + tempDir.toAbsolutePath() + " is read-only", e.getMessage());
            assertThrows(UnsupportedOperationException.class, () -> storage.stage(1L, closing(stageClosed)));
            assertThrows(UnsupportedOperationException.class, () -> storage.write(1L, out -> out.write(1)));
            assertThrows(UnsupportedOperationException.class, () -> storage.delete(1L));
            assertThrows(UnsupportedOperationException.class, storage::rebuild);
            assertThrows(UnsupportedOperationException.class, () -> storage.setTrackStatistics(true));
            storage.setTrackStatistics(false);

            assertTrue(saveClosed.get());
            assertTrue(stageClosed.get());
        }
        assertEquals(before, snapshot(tempDir));
    }

    /**
     * The contract of IStorage: a null id is a NullPointerException, and save() and stage() close the input anyway.
     */
    @Test
    void aNullIdIsANullPointerException() throws Exception {
        try (FileStorage original = writable(tempDir, "dt")) {
            original.save(1L, bytes("one"));
        }
        try (ReadOnlyFileStorage storage = readOnly(tempDir, "dt")) {
            AtomicBoolean saveClosed = new AtomicBoolean();
            AtomicBoolean stageClosed = new AtomicBoolean();

            assertThrows(NullPointerException.class, () -> storage.save(null, closing(saveClosed)));
            assertThrows(NullPointerException.class, () -> storage.stage(null, closing(stageClosed)));
            assertThrows(NullPointerException.class, () -> storage.write(null, out -> out.write(1)));
            assertThrows(NullPointerException.class, () -> storage.delete(null));

            assertTrue(saveClosed.get());
            assertTrue(stageClosed.get());
        }
    }

    @Test
    void withoutARootAChangeIsRefusedAllTheSame() {
        ReadOnlyFileStorage storage = new ReadOnlyFileStorage();
        AtomicBoolean closed = new AtomicBoolean();

        UnsupportedOperationException e = assertThrows(UnsupportedOperationException.class,
                () -> storage.save(1L, closing(closed)));
        assertEquals("The storage is read-only", e.getMessage());
        assertTrue(closed.get());
        assertThrows(UnsupportedOperationException.class, () -> storage.write(1L, out -> out.write(1)));
        assertThrows(UnsupportedOperationException.class, () -> storage.delete(1L));
        assertThrows(UnsupportedOperationException.class, storage::rebuild);
    }

    @Test
    void aMissingRootIsRefusedAndNotCreated() {
        Path root = tempDir.resolve("missing");
        ReadOnlyFileStorage storage = new ReadOnlyFileStorage();
        storage.setRootDirectory(root.toString());
        assertThrows(StorageException.class, storage::init);
        assertFalse(Files.exists(root));
    }

    @Test
    void initLeavesTheTreeUntouched() throws Exception {
        try (FileStorage original = writable(tempDir, "dt")) {
            original.save(1L, bytes("one"));
            original.save(1234567L, bytes("many"));
        }
        // As written by a version before 0.3.0: no layout file.
        Files.delete(tempDir.resolve(StorageLayout.FILENAME));
        Files.writeString(tempDir.resolve("info.properties"),
                "size=2\ntotalsize=7\nlastUpdate=01.01.2026 00:00:00\n");
        Map<String, String> before = snapshot(tempDir);

        try (ReadOnlyFileStorage storage = readOnly(tempDir, "dt")) {
            assertEquals(2L, storage.getStorageInfo().getFileCount());
        }

        assertEquals(before, snapshot(tempDir));
        assertFalse(Files.exists(tempDir.resolve(StorageLayout.FILENAME)));
        assertFalse(Files.exists(tempDir.resolve("statistics")));
    }

    @Test
    void aStorageOfAnotherLayoutIsRefused() throws Exception {
        try (FileStorage original = writable(tempDir, "gz")) {
            original.save(1L, bytes("one"));
        }
        assertThrows(StorageException.class, () -> readOnly(tempDir, "dt"));
    }

    @Test
    void filesAreRead() throws Exception {
        try (FileStorage original = writable(tempDir, "dt")) {
            original.save(1L, bytes("one"));
            original.save(1234567L, bytes("many"));
        }
        try (ReadOnlyFileStorage storage = readOnly(tempDir, "dt")) {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            storage.read(1L, out);
            assertEquals("one", out.toString(StandardCharsets.UTF_8));
            try (InputStream in = storage.readAsStream(1234567L)) {
                assertEquals("many", text(in));
            }
            assertEquals(4L, storage.size(1234567L));
            assertEquals(0L, storage.size(5L));
            assertTrue(storage.isExists(1L));
            assertFalse(storage.isExists(5L));
            List<Long> ids = new ArrayList<>();
            storage.forEachId(ids::add);
            assertEquals(List.of(1L, 1234567L), ids.stream().sorted().toList());
        }
    }

    @Test
    void theStatisticsOfAnotherInstanceAreSeen() throws Exception {
        TestClock clock = new TestClock(Instant.parse("2026-03-10T12:00:00Z"), ZoneOffset.UTC);
        LocalDate day = LocalDate.of(2026, 3, 10);
        try (FileStorage tracked = FileStorageStatisticsTest.tracked(tempDir, clock)) {
            FileStorageStatisticsTest.saveAt(tracked, 1, "12345", clock);
            clock.advance(Duration.ofDays(1));
            FileStorageStatisticsTest.saveAt(tracked, 2, "123", clock);
        }
        long files;
        List<?> days;
        try (FileStorage again = writable(tempDir, "dt")) {
            again.setClock(clock);
            again.setStatisticsZone(ZoneOffset.UTC);
            again.init();
            files = again.getStorageInfo().getFileCount();
            days = again.getStorageInfo().getDays(day, LocalDate.MAX);
        }
        assertEquals(2L, files);

        try (ReadOnlyFileStorage storage = new ReadOnlyFileStorage()) {
            storage.setRootDirectory(tempDir.toString());
            storage.setClock(clock);
            storage.setStatisticsZone(ZoneOffset.UTC);
            storage.init();
            assertEquals(files, storage.getStorageInfo().getFileCount());
            assertEquals(days, storage.getStorageInfo().getDays(day, LocalDate.MAX));
        }
    }

    @Test
    void gzipOverReadOnlyStoragesReadsAndSizes() throws Exception {
        Path data = Files.createDirectories(tempDir.resolve("data"));
        Path sizes = Files.createDirectories(tempDir.resolve("sizes"));
        Path emptySizes = Files.createDirectories(tempDir.resolve("emptysizes"));
        String content = "hello hello hello hello hello";
        try (FileStorage gz = writable(data, "gz"); FileStorage filesizes = writable(sizes, "dt")) {
            GzipProxyStorage writer = new GzipProxyStorage();
            writer.setOriginalStorage(gz);
            writer.setFilesizeStorage(filesizes);
            writer.save(1L, bytes(content));
        }
        Map<String, String> before = snapshot(tempDir);

        try (ReadOnlyFileStorage gz = readOnly(data, "gz"); ReadOnlyFileStorage filesizes = readOnly(emptySizes, "dt")) {
            GzipProxyStorage reader = new GzipProxyStorage();
            reader.setOriginalStorage(gz);
            reader.setFilesizeStorage(filesizes);
            try (InputStream in = reader.readAsStream(1L)) {
                assertEquals(content, text(in));
            }
            assertEquals(content.length(), reader.size(1L));
        }
        assertEquals(before, snapshot(tempDir));
    }
}
