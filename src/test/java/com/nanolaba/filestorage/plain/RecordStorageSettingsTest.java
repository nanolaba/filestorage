package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StorageException;
import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.util.List;
import java.util.Properties;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.plain.RecordStorageTest.opened;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * How a {@link RecordStorage} is set up and which roots it opens.
 */
class RecordStorageSettingsTest {

    @TempDir
    Path tempDir;

    private static RecordStorage storage(Path root, int recordSize, int recordsPerFile) {
        RecordStorage storage = new RecordStorage();
        storage.setRootDirectory(root.toString());
        storage.setRecordSize(recordSize);
        storage.setRecordsPerFile(recordsPerFile);
        return storage;
    }

    private String refusal(RecordStorage storage) {
        return assertThrows(StorageException.class, storage::init).getMessage();
    }

    @Test
    void theDefaults() {
        RecordStorage storage = new RecordStorage();

        assertNull(storage.getRootDirectory());
        assertEquals(32, storage.getRecordSize());
        assertEquals(65536, storage.getRecordsPerFile());
        assertTrue(storage.isSyncOnSave());
        assertTrue(storage.isCreateRootDirectory());
    }

    @Test
    void theSettingsAreKept() {
        RecordStorage storage = storage(Path.of("some"), 8, 1);
        storage.setSyncOnSave(false);
        storage.setCreateRootDirectory(false);

        assertEquals("some", storage.getRootDirectory());
        assertEquals(8, storage.getRecordSize());
        assertEquals(1, storage.getRecordsPerFile());
        assertFalse(storage.isSyncOnSave());
        assertFalse(storage.isCreateRootDirectory());

        storage.setRecordSize(256);
        assertEquals(256, storage.getRecordSize());
        storage.setRootDirectoryFile(tempDir.toFile());
        assertEquals(tempDir.toAbsolutePath().toString(), storage.getRootDirectory());
    }

    @Test
    void invalidSettingsAreRefused() {
        RecordStorage storage = new RecordStorage();

        for (int size : new int[]{-8, 0, 4, 7, 24, 33, 512}) {
            assertEquals("The size of a record must be 8, 16, 32, 64, 128 or 256 bytes: " + size,
                    assertThrows(IllegalArgumentException.class, () -> storage.setRecordSize(size)).getMessage());
        }
        for (int count : new int[]{-1, 0}) {
            assertEquals("The number of records in a file must be positive: " + count,
                    assertThrows(IllegalArgumentException.class, () -> storage.setRecordsPerFile(count))
                            .getMessage());
        }
        assertEquals(32, storage.getRecordSize());
        assertEquals(65536, storage.getRecordsPerFile());
    }

    @Test
    void initNeedsARoot() {
        assertEquals("The root directory is not set", refusal(new RecordStorage()));
    }

    @Test
    void aStorageIsUsedOnlyAfterInit() {
        RecordStorage storage = new RecordStorage();
        storage.setRootDirectory(tempDir.toString());

        for (Executable use : List.<Executable>of(
                () -> storage.save(1L, bytes("1")),
                () -> storage.write(1L, out -> out.write(1)),
                () -> storage.readAsStream(1L),
                () -> storage.isExists(1L),
                () -> storage.delete(1L),
                () -> storage.forEachId(id -> { }),
                storage::getStorageInfo)) {
            assertEquals("RecordStorage.init() was not called",
                    assertThrows(IllegalStateException.class, use).getMessage());
        }
    }

    @Test
    void aNewRootIsCreatedAndLogged() throws Exception {
        Path root = tempDir.resolve("new/storage");

        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            opened(root);
            opened(root);
            entries = memory.getEntries(RecordStorage.class);
        }

        assertEquals(1, entries.size(), entries.toString());
        assertEquals(LogEntry.LogEntryLevel.INFO, entries.get(0).getLevel());
        assertEquals("Creating a new storage in " + root, entries.get(0).getFormattedMessage());
        Properties format = StorageLayout.load(root);
        assertEquals("32", format.getProperty("recordSize"));
        assertEquals("65536", format.getProperty("recordsPerFile"));
        assertEquals(2, format.size());
    }

    @Test
    void aMissingRootIsRefusedIfItMayNotBeCreated() {
        Path root = tempDir.resolve("misspelt");
        RecordStorage storage = storage(root, 32, 65536);
        storage.setCreateRootDirectory(false);

        assertEquals("The root directory of the storage does not exist: " + root, refusal(storage));
        assertFalse(Files.exists(root));
    }

    @Test
    void aRootThatCantBeCreatedFailsInit() throws Exception {
        Path root = Files.writeString(tempDir.resolve("file"), "not a directory").resolve("root");

        StorageException e = assertThrows(StorageException.class, () -> opened(root));

        assertEquals("Can't create the root directory of the storage " + root, e.getMessage());
        assertInstanceOf(IOException.class, e.getCause());
    }

    @Test
    void theSettingsOfAnOpenStorageDoNotChangeItsFormat() throws Exception {
        RecordStorage storage = opened(tempDir);
        storage.save(100L, bytes("1"));

        storage.setRecordSize(64);
        storage.setRecordsPerFile(10);
        storage.setRootDirectory("elsewhere");

        assertEquals("1", text(storage.readAsStream(100L)));
        storage.save(101L, bytes("2"));
        assertEquals("2", text(opened(tempDir).readAsStream(101L)));
    }

    @Test
    void largerRecordsHoldLongerContents() throws Exception {
        RecordStorage storage = storage(tempDir, 128, 10);
        storage.init();
        String content = "x".repeat(123);

        storage.save(25L, bytes(content));

        assertEquals(content, text(storage.readAsStream(25L)));
        assertEquals(6 * 128, Files.size(tempDir.resolve("2.rec")));
    }

    /**
     * An existing root is not written: a process that may only read it can open it.
     */
    @Test
    void openingAnExistingRootWritesNothing() throws Exception {
        opened(tempDir);
        Path file = tempDir.resolve("storage.properties");
        FileTime old = FileTime.from(Instant.parse("2026-01-02T03:04:05Z"));
        Files.setLastModifiedTime(file, old);

        opened(tempDir);

        assertEquals(old, Files.getLastModifiedTime(file));
    }

    @Test
    void anotherFormatIsRefused() throws Exception {
        storage(tempDir, 64, 100).init();

        String kept = "The storage in " + tempDir + " keeps records of 64 bytes, 100 in a file (see "
                + "storage.properties), but this RecordStorage is set up for records of ";
        assertEquals(kept + "32 bytes, 100 in a file", refusal(storage(tempDir, 32, 100)));
        assertEquals(kept + "64 bytes, 200 in a file", refusal(storage(tempDir, 64, 200)));
        storage(tempDir, 64, 100).init();
    }

    @Test
    void spacesAroundTheKeptFormatDoNotMatter() throws Exception {
        Files.writeString(tempDir.resolve("storage.properties"), "recordSize=32 \nrecordsPerFile=65536 \n");

        opened(tempDir).save(1L, bytes("1"));
    }

    @Test
    void theRootOfAFileStorageIsRefused() throws Exception {
        FileStorage files = new FileStorage();
        files.setRootDirectory(tempDir.toString());
        files.init();

        String refused = "The storage in " + tempDir + " is not a RecordStorage: its storage.properties has no "
                + "recordSize or recordsPerFile";
        assertEquals(refused, refusal(storage(tempDir, 32, 65536)));

        Files.writeString(tempDir.resolve("storage.properties"), "recordSize=32\n");
        assertEquals(refused, refusal(storage(tempDir, 32, 65536)));
        Files.writeString(tempDir.resolve("storage.properties"), "recordsPerFile=65536\n");
        assertEquals(refused, refusal(storage(tempDir, 32, 65536)));
    }

    /**
     * A root without storage.properties: of a FileStorage before 0.3.0, or of records whose format is lost.
     */
    @Test
    void filesOfAnUnknownFormatAreRefused() throws Exception {
        for (String name : new String[]{"123", "-12", "7.dt", "15.rec", "-1.rec"}) {
            Path root = Files.createDirectory(tempDir.resolve("root of " + name));
            Files.createDirectory(root.resolve(name));

            assertEquals("The directory " + root + " holds files of another storage, like " + name
                    + ", and no storage.properties", refusal(storage(root, 32, 65536)));
            assertFalse(Files.exists(root.resolve("storage.properties")));
        }
    }

    @Test
    void otherFilesInTheRootAreLeftAlone() throws Exception {
        for (String name : new String[]{"statistics", "readme.txt", "a7.dt", "7a", "storage.properties.x1.tmp"}) {
            Files.createDirectory(tempDir.resolve(name));
        }

        opened(tempDir).save(1L, bytes("1"));

        assertTrue(Files.exists(tempDir.resolve("0.rec")));
    }

    @Test
    void aFileStorageRefusesTheRootOfRecords() throws Exception {
        opened(tempDir);
        FileStorage files = new FileStorage();
        files.setRootDirectory(tempDir.toString());

        StorageException e = assertThrows(StorageException.class, files::init);

        assertEquals("Can't read the layout of the storage in " + tempDir, e.getMessage());
    }

    /**
     * Unlike a FileStorage, whose files tell their layout, records can't be read without their format.
     */
    @Test
    void aFormatThatCantBeKeptFailsInit() throws Exception {
        IOException failure = new IOException("disk full");
        RecordStorage storage = new RecordStorage() {
            @Override
            void forceFile(RandomAccessFile file) throws IOException {
                throw failure;
            }
        };
        storage.setRootDirectory(tempDir.toString());

        StorageException e = assertThrows(StorageException.class, storage::init);

        assertEquals("Can't read or keep the format of the storage in " + tempDir, e.getMessage());
        assertEquals(failure, e.getCause());
        assertThrows(IllegalStateException.class, () -> storage.save(1L, bytes("1")));
    }
}
