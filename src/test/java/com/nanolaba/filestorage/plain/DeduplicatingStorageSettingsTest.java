package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.memory.MemoryStorage;
import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Properties;
import java.util.stream.Stream;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.plain.DeduplicatingStorageTest.contents;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * How a {@link DeduplicatingStorage} is set up and which roots it opens: with the wrong references every content would
 * look like garbage.
 */
class DeduplicatingStorageSettingsTest {

    @TempDir
    Path tempDir;

    private static DeduplicatingStorage storage(Path root, IStorage references) {
        DeduplicatingStorage storage = new DeduplicatingStorage();
        storage.setRootDirectory(root.toString());
        storage.setReferences(references);
        return storage;
    }

    private static DeduplicatingStorage opened(Path root, IStorage references) throws StorageException {
        DeduplicatingStorage storage = storage(root, references);
        storage.init();
        return storage;
    }

    private static String refusal(DeduplicatingStorage storage) {
        StorageException e = assertThrows(StorageException.class, storage::init);
        assertNull(e.getFileId());
        assertThrows(IllegalStateException.class, () -> storage.isExists(1L));
        return e.getMessage();
    }

    @Test
    void theDefaults() {
        DeduplicatingStorage storage = new DeduplicatingStorage();

        assertNull(storage.getRootDirectory());
        assertNull(storage.getReferences());
        assertTrue(storage.isSyncOnSave());
        assertTrue(storage.isCreateRootDirectory());
        Duration behind = Duration.between(storage.clock.instant(), Instant.now()).abs();
        assertTrue(behind.compareTo(Duration.ofMinutes(1)) < 0, "the clock of the system");
    }

    @Test
    void theSettingsAreKept() {
        MemoryStorage references = new MemoryStorage();
        DeduplicatingStorage storage = storage(Path.of("some"), references);
        storage.setSyncOnSave(false);
        storage.setCreateRootDirectory(false);

        assertEquals("some", storage.getRootDirectory());
        assertSame(references, storage.getReferences());
        assertFalse(storage.isSyncOnSave());
        assertFalse(storage.isCreateRootDirectory());

        storage.setRootDirectoryFile(tempDir.toFile());
        assertEquals(tempDir.toAbsolutePath().toString(), storage.getRootDirectory());
    }

    @Test
    void initNeedsARoot() {
        assertEquals("The root directory is not set", refusal(new DeduplicatingStorage()));
    }

    @Test
    void aStorageIsUsedOnlyAfterInit() {
        DeduplicatingStorage storage = storage(tempDir, null);
        boolean[] closed = new boolean[1];

        for (Executable use : List.<Executable>of(
                () -> storage.save(1L, new ByteArrayInputStream(new byte[1]) {
                    @Override
                    public void close() {
                        closed[0] = true;
                    }
                }),
                () -> storage.write(1L, out -> out.write(1)),
                () -> storage.readAsStream(1L),
                () -> storage.readTail(1L, 1),
                () -> storage.size(1L),
                () -> storage.isExists(1L),
                () -> storage.delete(1L),
                () -> storage.forEachId(id -> { }),
                storage::rebuild,
                storage::getStorageInfo)) {
            assertEquals("DeduplicatingStorage.init() was not called",
                    assertThrows(IllegalStateException.class, use).getMessage());
        }
        assertTrue(closed[0], "every save closes its input");
    }

    @Test
    void aNewStorageIsCreatedAndLogged() throws Exception {
        Path root = tempDir.resolve("new/storage");
        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            opened(root, new MemoryStorage()).save(1L, bytes("123"));
            entries = memory.getEntries();
        }

        assertEquals(List.of("Creating a new storage in " + root),
                entries.stream().map(LogEntry::getFormattedMessage).toList());
        assertEquals(1, contents(root).size());
        assertFalse(Files.exists(root.resolve("references")), "they are elsewhere");
    }

    @Test
    void aMissingRootIsCreatedOnlyIfAllowed() {
        Path root = tempDir.resolve("missing");
        DeduplicatingStorage storage = storage(root, null);
        storage.setCreateRootDirectory(false);

        assertEquals("The root directory of the storage does not exist: " + root, refusal(storage));
        assertFalse(Files.exists(root));
    }

    @Test
    void aRootThatCantBeCreatedFails() throws Exception {
        Path file = Files.writeString(tempDir.resolve("file"), "");

        assertEquals("Can't create the root directory of the storage " + file.resolve("root"),
                refusal(storage(file.resolve("root"), null)));
    }

    @Test
    void theRootSaysWhatItHolds() throws Exception {
        opened(tempDir, null);
        Properties properties = StorageLayout.load(tempDir);
        assertEquals("SHA-256", properties.getProperty("contents"));
        assertEquals("inside", properties.getProperty("references"));

        Path other = tempDir.resolve("other");
        opened(other, new MemoryStorage());
        assertEquals("outside", StorageLayout.load(other).getProperty("references"));
    }

    @Test
    void anExistingStorageIsOpenedWithoutAWrite() throws Exception {
        opened(tempDir, null).save(1L, bytes("123"));
        List<String> before = snapshot();

        DeduplicatingStorage again = storage(tempDir, null);
        again.setCreateRootDirectory(false);
        again.init();

        assertEquals("123", text(again.readAsStream(1L)));
        assertEquals(before, snapshot());
    }

    private List<String> snapshot() throws IOException {
        try (Stream<Path> files = Files.walk(tempDir)) {
            return files.map(file -> {
                try {
                    return file + " " + Files.getLastModifiedTime(file);
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
            }).sorted().toList();
        }
    }

    /**
     * An empty storage of references in the place of a lost one would turn every content into garbage.
     */
    @Test
    void lostReferencesFailInit() throws Exception {
        opened(tempDir, null).save(1L, bytes("123"));
        Files.move(tempDir.resolve("references"), tempDir.resolve("moved"));

        assertEquals("The root directory of the storage does not exist: " + tempDir.resolve("references"),
                refusal(storage(tempDir, null)));
        assertFalse(Files.exists(tempDir.resolve("references")));
    }

    @Test
    void otherReferencesAreRefused() throws Exception {
        Path inside = tempDir.resolve("inside");
        Path outside = tempDir.resolve("outside");
        opened(inside, null);
        opened(outside, new MemoryStorage());

        assertEquals("The storage in " + inside + " keeps its references inside (see storage.properties), but this "
                + "DeduplicatingStorage is set up for references outside", refusal(storage(inside, new MemoryStorage())));
        assertEquals("The storage in " + outside + " keeps its references outside (see storage.properties), but this "
                + "DeduplicatingStorage is set up for references inside", refusal(storage(outside, null)));
        assertFalse(Files.exists(outside.resolve("references")));
    }

    @Test
    void theRootOfAnotherStorageIsRefused() throws Exception {
        Path files = tempDir.resolve("files");
        FileStorage other = new FileStorage();
        other.setRootDirectory(files.toString());
        other.init();
        assertEquals("The storage in " + files + " is not a DeduplicatingStorage, see its storage.properties",
                refusal(storage(files, null)));

        Path old = Files.createDirectories(tempDir.resolve("old"));
        Files.writeString(old.resolve("1.dt"), "saved before 0.3.0");
        assertEquals("The directory " + old + " holds files of another storage, like 1.dt, and no storage.properties",
                refusal(storage(old, null)));
    }

    @Test
    void otherStoragesRefuseTheRoot() throws Exception {
        opened(tempDir, null);
        FileStorage files = new FileStorage();
        files.setRootDirectory(tempDir.toString());
        assertThrows(StorageException.class, files::init);
        RecordStorage records = new RecordStorage();
        records.setRootDirectory(tempDir.toString());
        assertThrows(StorageException.class, records::init);
    }

    @Test
    void aRootThatCantBeReadOrMarkedFails() throws Exception {
        Files.createDirectory(tempDir.resolve(StorageLayout.FILENAME));

        assertEquals("Can't open the storage in " + tempDir, refusal(storage(tempDir, null)));
    }
}
