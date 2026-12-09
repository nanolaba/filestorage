package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.TestClock;
import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * How a {@link FileStorage} is set up and opened.
 */
class FileStorageSettingsTest {

    @TempDir
    Path tempDir;

    @Test
    void theDefaults() {
        FileStorage storage = new FileStorage();

        assertNull(storage.getRootDirectory());
        assertEquals("dt", storage.getDatafileExtension());
        assertEquals(3, storage.getMaxSubdirNameLength());
        assertEquals(64 * 1024, storage.getBufferSize());
        assertTrue(storage.isCreateRootDirectory());
        assertTrue(storage.isSyncOnSave());
        assertFalse(storage.isTrackStatistics());
        assertEquals(Clock.systemUTC(), storage.getClock());
        assertEquals(ZoneId.systemDefault(), storage.getStatisticsZone());
        assertEquals(Duration.ofSeconds(5), storage.getStatisticsFlushInterval());
        assertEquals(LocalTime.of(3, 0), storage.getRebuildTime());
        assertEquals(Duration.ofDays(1), storage.getTemporaryFileMaxAge());
    }

    @Test
    void theSettingsAreKept() {
        FileStorage storage = new FileStorage();
        Clock clock = new TestClock(Instant.parse("2026-03-10T12:00:00Z"), ZoneOffset.UTC);

        storage.setRootDirectory("some/root");
        storage.setDatafileExtension("gz");
        storage.setMaxSubdirNameLength(1);
        storage.setBufferSize(1);
        storage.setCreateRootDirectory(false);
        storage.setSyncOnSave(false);
        storage.setTrackStatistics(true);
        storage.setClock(clock);
        storage.setStatisticsZone(ZoneId.of("Europe/Berlin"));
        storage.setStatisticsFlushInterval(Duration.ofNanos(1));
        storage.setRebuildTime(LocalTime.of(4, 30));
        storage.setTemporaryFileMaxAge(Duration.ZERO);
        storage.setRebuildDelayAfterInit(Duration.ZERO);

        assertEquals("some/root", storage.getRootDirectory());
        assertEquals("gz", storage.getDatafileExtension());
        assertEquals(1, storage.getMaxSubdirNameLength());
        assertEquals(1, storage.getBufferSize());
        assertFalse(storage.isCreateRootDirectory());
        assertFalse(storage.isSyncOnSave());
        assertTrue(storage.isTrackStatistics());
        assertSame(clock, storage.getClock());
        assertEquals(ZoneId.of("Europe/Berlin"), storage.getStatisticsZone());
        assertEquals(Duration.ofNanos(1), storage.getStatisticsFlushInterval());
        assertEquals(LocalTime.of(4, 30), storage.getRebuildTime());
        assertEquals(Duration.ZERO, storage.getTemporaryFileMaxAge());

        storage.setRebuildTime(null);
        assertNull(storage.getRebuildTime());
        storage.setRootDirectoryFile(tempDir.resolve("other").toFile());
        assertEquals(tempDir.resolve("other").toAbsolutePath().toString(), storage.getRootDirectory());
    }

    @Test
    void invalidSettingsAreRefused() {
        FileStorage storage = new FileStorage();

        assertThrows(IllegalArgumentException.class, () -> storage.setBufferSize(-1));
        assertThrows(IllegalArgumentException.class, () -> storage.setMaxSubdirNameLength(-1));
        // a separator at the start is no extension either
        assertThrows(IllegalArgumentException.class, () -> storage.setDatafileExtension("/gz"));
        assertThrows(IllegalArgumentException.class, () -> storage.setDatafileExtension("\\gz"));
        assertThrows(IllegalArgumentException.class, () -> storage.setStatisticsFlushInterval(Duration.ofNanos(-1)));
        assertThrows(IllegalArgumentException.class, () -> storage.setRebuildDelayAfterInit(null));
        assertThrows(IllegalArgumentException.class, () -> storage.setRebuildDelayAfterInit(Duration.ofNanos(-1)));
        assertThrows(IllegalArgumentException.class, () -> storage.setTemporaryFileMaxAge(null));
        assertThrows(IllegalArgumentException.class, () -> storage.setTemporaryFileMaxAge(Duration.ofNanos(-1)));
        assertThrows(NullPointerException.class, () -> storage.setClock(null));
        assertThrows(NullPointerException.class, () -> storage.setStatisticsZone(null));

        assertEquals(3, storage.getMaxSubdirNameLength());
        assertEquals(64 * 1024, storage.getBufferSize());
        assertEquals("dt", storage.getDatafileExtension());
        assertEquals(Duration.ofDays(1), storage.getTemporaryFileMaxAge());
    }

    @Test
    void aNullIdHasNoFile() {
        FileStorage storage = new FileStorage();

        // it used to be <root>/nul/l.dt
        NullPointerException e = assertThrows(NullPointerException.class,
                () -> storage.getFileForId(tempDir.toString(), null));
        assertEquals("id", e.getMessage());
        assertThrows(NullPointerException.class, () -> storage.serializeId(null));
    }

    @Test
    void aBufferOfOneByteCopiesTheWholeFile() throws Exception {
        FileStorage storage = opened(tempDir);
        storage.setBufferSize(1);

        storage.save(1L, bytes("12345"));
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        storage.read(1L, out);

        assertEquals("12345", out.toString(StandardCharsets.UTF_8));
    }

    private static FileStorage opened(Path root) throws Exception {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(root.toString());
        storage.init();
        return storage;
    }

    @Test
    void initNeedsARoot() {
        StorageException e = assertThrows(StorageException.class, () -> new FileStorage().init());

        assertEquals("The root directory is not set", e.getMessage());
    }

    @Test
    void aStorageIsUsedOnlyAfterInit() {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(tempDir.toString());

        for (Executable use : List.<Executable>of(
                storage::getStorageInfo,
                storage::rebuild,
                () -> storage.save(1L, bytes("1")),
                () -> storage.stage(1L, bytes("1")),
                () -> storage.write(1L, out -> out.write(1)),
                () -> storage.delete(1L))) {
            IllegalStateException e = assertThrows(IllegalStateException.class, use);
            assertEquals("FileStorage.init() was not called", e.getMessage());
        }
        assertDoesNotThrow(storage::close);
    }

    @Test
    void aNewRootIsCreatedAndLogged() throws Exception {
        Path root = tempDir.resolve("new/storage");

        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            opened(root);
            entries = memory.getEntries(FileStorage.class);
        }

        assertTrue(Files.isDirectory(root));
        assertEquals(1, entries.size(), entries.toString());
        assertEquals(LogEntry.LogEntryLevel.INFO, entries.get(0).getLevel());
        assertEquals("Creating a new storage in " + root, entries.get(0).getFormattedMessage());
    }

    @Test
    void anExistingRootIsOpenedSilently() throws Exception {
        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            opened(tempDir);
            entries = memory.getEntries(FileStorage.class);
        }

        assertEquals(List.of(), entries);
    }

    @Test
    void aRootThatCantBeCreatedFailsInit() throws Exception {
        Path file = Files.writeString(tempDir.resolve("file"), "not a directory");

        StorageException e = assertThrows(StorageException.class, () -> opened(file.resolve("root")));

        assertEquals("Can't create the root directory of the storage " + file.resolve("root"), e.getMessage());
        assertInstanceOf(IOException.class, e.getCause());
    }

    @Test
    void aDamagedLayoutFailsInit() throws Exception {
        Files.writeString(tempDir.resolve(StorageLayout.FILENAME), "datafileExtension=dt\n");

        StorageException e = assertThrows(StorageException.class, () -> opened(tempDir));

        assertEquals("Can't read the layout of the storage in " + tempDir, e.getMessage());
        assertInstanceOf(IOException.class, e.getCause());
    }

    @Test
    void theKeptLayoutIsNamedWhenItDiffers() throws Exception {
        new StorageLayout("gz", 2).write(tempDir);

        StorageException e = assertThrows(StorageException.class, () -> opened(tempDir));

        assertEquals("The storage in " + tempDir + " keeps files *.gz in directories of 2 digits (see "
                + "storage.properties), but this FileStorage is set up for files *.dt in directories of 3 digits",
                e.getMessage());
    }

    @Test
    void theFilesAreNamedWhenTheyDiffer() throws Exception {
        Files.createDirectories(tempDir.resolve("12"));

        StorageException e = assertThrows(StorageException.class, () -> opened(tempDir));

        assertEquals("The storage in " + tempDir + " has directories of 2 digits, like 12, but this FileStorage is "
                + "set up for files *.dt in directories of 3 digits", e.getMessage());
    }

    /**
     * A storage this process may only read keeps no layout file: it is checked against its files on every start.
     */
    @Test
    void aLayoutThatCantBeKeptIsLoggedAtDebug() throws Exception {
        IOException failure = new IOException("read-only file system");
        FileStorage storage = new FileStorage() {
            @Override
            void writeLayout(StorageLayout layout, Path root) throws IOException {
                throw failure;
            }
        };
        storage.setRootDirectory(tempDir.toString());

        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            storage.init();
            entries = memory.getEntries(FileStorage.class);
        }

        assertEquals(1, entries.size(), entries.toString());
        assertEquals(LogEntry.LogEntryLevel.DEBUG, entries.get(0).getLevel());
        assertSame(failure, entries.get(0).getThrowable());
        assertEquals("Can't keep the layout of the storage in " + tempDir, entries.get(0).getFormattedMessage());
        storage.save(1L, bytes("1"));
        assertEquals("1", text(storage.readAsStream(1L)));
        assertFalse(Files.exists(tempDir.resolve(StorageLayout.FILENAME)));
    }

    @Test
    void initKeepsTheLayout() throws Exception {
        opened(tempDir);

        assertEquals(new StorageLayout("dt", 3), StorageLayout.read(tempDir));
    }

    /**
     * init() again, as a container may call it, replaces the statistics: the previous ones stop their threads.
     */
    @Test
    void initAgainClosesThePreviousStatistics() throws Exception {
        try (FileStorage storage = FileStorageStatisticsTest.tracked(tempDir, Clock.systemUTC())) {
            FileStorageInfo first = FileStorageStatisticsTest.info(storage);

            storage.init();

            assertTrue(first.isClosed());
            FileStorageInfo second = FileStorageStatisticsTest.info(storage);
            assertNotSame(first, second);
            assertFalse(second.isClosed());
            assertTrue(second.tracking());
        }
    }

    @Test
    void withoutTrackingNothingIsTracked() throws Exception {
        FileStorage storage = opened(tempDir);

        FileStorageInfo info = FileStorageStatisticsTest.info(storage);

        assertNotNull(info);
        assertFalse(info.tracking());
    }
}
