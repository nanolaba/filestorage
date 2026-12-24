package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.memory.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.plain.PackRoots.contents;
import static com.nanolaba.filestorage.plain.PackRoots.names;
import static com.nanolaba.filestorage.plain.PackRoots.opened;
import static com.nanolaba.filestorage.plain.PackRoots.storage;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * How a {@link PackStorage} is set up, which roots it opens, and its end.
 */
class PackStorageSettingsTest {

    @TempDir
    Path tempDir;

    private static String refusal(PackStorage storage) {
        return assertThrows(StorageException.class, storage::init).getMessage();
    }

    @Test
    void theDefaults() {
        PackStorage storage = new PackStorage();

        assertNull(storage.getRootDirectory());
        assertEquals(1024 * 1024, storage.getMaxPackedSize());
        assertEquals(256 * 1024 * 1024, storage.getSegmentSize());
        assertNull(storage.getLargeStorage());
        assertTrue(storage.isSyncOnSave());
        assertTrue(storage.isCreateRootDirectory());
    }

    @Test
    void theSettingsAreKept() {
        PackStorage storage = new PackStorage();
        MemoryStorage large = new MemoryStorage();
        storage.setRootDirectory("some");
        storage.setMaxPackedSize(1);
        storage.setSegmentSize(1);
        storage.setLargeStorage(large);
        storage.setSyncOnSave(false);
        storage.setCreateRootDirectory(false);

        assertEquals("some", storage.getRootDirectory());
        assertEquals(1, storage.getMaxPackedSize());
        assertEquals(1, storage.getSegmentSize());
        assertSame(large, storage.getLargeStorage());
        assertFalse(storage.isSyncOnSave());
        assertFalse(storage.isCreateRootDirectory());

        storage.setMaxPackedSize(64 * 1024 * 1024);
        assertEquals(64 * 1024 * 1024, storage.getMaxPackedSize());
        storage.setSegmentSize(1024 * 1024 * 1024);
        assertEquals(1024 * 1024 * 1024, storage.getSegmentSize());
        storage.setRootDirectoryFile(tempDir.toFile());
        assertEquals(tempDir.toAbsolutePath().toString(), storage.getRootDirectory());
    }

    @Test
    void invalidSettingsAreRefused() {
        PackStorage storage = new PackStorage();

        for (int size : new int[]{-1, 0, 64 * 1024 * 1024 + 1}) {
            assertEquals("The largest packed file must have 1 to 67108864 bytes: " + size,
                    assertThrows(IllegalArgumentException.class, () -> storage.setMaxPackedSize(size)).getMessage());
        }
        for (int size : new int[]{-1, 0, 1024 * 1024 * 1024 + 1}) {
            assertEquals("The size of a segment must be 1 to 1073741824 bytes: " + size,
                    assertThrows(IllegalArgumentException.class, () -> storage.setSegmentSize(size)).getMessage());
        }
        assertEquals(1024 * 1024, storage.getMaxPackedSize());
        assertEquals(256 * 1024 * 1024, storage.getSegmentSize());
    }

    @Test
    void initNeedsARoot() {
        assertEquals("The root directory is not set", refusal(new PackStorage()));
    }

    @Test
    void aMissingRootIsCreatedOnlyIfAllowed() throws Exception {
        PackStorage storage = storage(tempDir.resolve("missing"));
        storage.setCreateRootDirectory(false);
        assertTrue(refusal(storage).startsWith("The root directory of the storage does not exist: "));

        storage.setCreateRootDirectory(true);
        storage.init();
        storage.close();
        assertTrue(Files.isDirectory(tempDir.resolve("missing")));
    }

    @Test
    void aStorageIsUsedOnlyWhileItIsOpen() throws Exception {
        PackStorage storage = storage(tempDir.resolve("pack"));
        assertNotOpen(storage);
        storage.close();

        storage.init();
        storage.save(1L, bytes("1"));
        storage.close();
        storage.close();
        assertNotOpen(storage);

        storage.init();
        assertEquals("1", text(storage.readAsStream(1L)));
        storage.close();
    }

    private static void assertNotOpen(PackStorage storage) {
        for (Executable use : List.<Executable>of(
                () -> storage.save(1L, bytes("1")),
                () -> storage.stage(1L, bytes("1")),
                () -> storage.write(1L, out -> out.write(1)),
                () -> storage.readAsStream(1L),
                () -> storage.size(1L),
                () -> storage.isExists(1L),
                () -> storage.delete(1L),
                () -> storage.forEachId(id -> { }),
                storage::rebuild,
                storage::getStorageInfo)) {
            assertEquals("The PackStorage is not open: init() was not called, or close() was",
                    assertThrows(IllegalStateException.class, use).getMessage());
        }
    }

    /**
     * The index is in the memory of one instance, so another one would not see what it saves.
     */
    @Test
    void aRootIsOpenOnce() throws Exception {
        Path root = tempDir.resolve("pack");
        PackStorage first = opened(root);
        first.save(1L, bytes("1"));

        assertEquals("The storage in " + root + " is open already, in this process or another: a PackStorage has one "
                + "instance for each root", refusal(storage(root)));
        assertEquals("The storage in " + root + " is open already, in this process or another: a PackStorage has one "
                + "instance for each root", refusal(first));

        first.save(2L, bytes("2"));
        first.close();
        assertEquals(Map.of(1L, "1", 2L, "2"), contents(root));
    }

    private final List<FileChannel> locks = new ArrayList<>();

    /**
     * A storage that notes the lock files it opens.
     */
    private PackStorage watched(Path root) {
        PackStorage storage = storage(root);
        storage.disk = new PackDisk() {
            @Override
            FileChannel openLock(Path file) throws IOException {
                FileChannel lock = super.openLock(file);
                locks.add(lock);
                return lock;
            }
        };
        return storage;
    }

    /**
     * On Linux a process loses its lock on a file as soon as it closes that file anywhere, so a refused instance would
     * let another process in.
     */
    @Test
    void aSecondInstanceLeavesTheLockAlone() throws Exception {
        Path root = Files.createDirectory(tempDir.resolve("pack"));
        PackStorage first = watched(root);
        first.init();

        refusal(watched(root));
        refusal(watched(root.resolve("../pack")));

        assertEquals(1, locks.size());
        assertTrue(locks.get(0).isOpen());
        first.close();
        assertFalse(locks.get(0).isOpen());
    }

    /**
     * The system says that another process has the lock.
     */
    @Test
    void aRootOfAnotherProcessIsRefused() throws Exception {
        Path root = tempDir.resolve("pack");
        opened(root).close();
        PackStorage storage = storage(root);
        List<String> events = new ArrayList<>();
        storage.disk = new PackDisk() {
            @Override
            FileChannel openLock(Path file) {
                events.add("open " + file.getFileName());
                return new RecordingChannel(events);
            }
        };

        assertEquals("The storage in " + root + " is open already, in this process or another: a PackStorage has one "
                + "instance for each root", refusal(storage));

        assertEquals(List.of("open storage.lock", "close"), events);
    }

    /**
     * By the library in another class loader, or by a storage that knows the root under another path.
     */
    @Test
    void aRootLockedElsewhereIsRefused() throws Exception {
        Path root = tempDir.resolve("pack");
        opened(root).close();
        PackStorage storage = watched(root);

        try (FileChannel other = FileChannel.open(root.resolve("storage.lock"), StandardOpenOption.WRITE)) {
            assertNotNull(other.tryLock());
            assertEquals("The storage in " + root + " is open already, in this process or another: a PackStorage has one "
                    + "instance for each root", refusal(storage));
            assertFalse(locks.get(0).isOpen());
        }

        storage.init();
        storage.close();
    }

    /**
     * Windows refuses to delete a file that is open, so this checks that all are closed there.
     */
    @Test
    void nothingStaysOpenAfterAFailure() throws Exception {
        Path root = tempDir.resolve("pack");
        opened(root).close();
        Files.write(root.resolve("000001.pack"), new byte[100]);

        refusal(storage(root));

        for (String name : names(root)) {
            Files.delete(root.resolve(name));
        }
        opened(root).close();
    }

    /**
     * A segment that stays open can't be deleted on Windows, and on Linux keeps its space when it is.
     */
    @Test
    void onlyTheLastSegmentIsOpen() throws Exception {
        List<RandomAccessFile> files = new ArrayList<>();
        PackStorage storage = storage(tempDir.resolve("pack"));
        storage.setSegmentSize(100);
        storage.disk = new PackDisk() {
            @Override
            void force(RandomAccessFile file) {
                files.add(file);
            }
        };
        storage.init();
        for (long id = 0; id < 10; id++) {
            storage.save(id, bytes("content"));
        }

        assertTrue(files.size() > 5, "new segments and full ones");
        for (RandomAccessFile file : files) {
            assertFalse(file.getFD().valid());
        }
        storage.close();
    }

    @Test
    void savesAfterTheEndFail() throws Exception {
        PackStorage storage = opened(tempDir.resolve("pack"));
        StagedSave staged = storage.stage(1L, bytes("1"));
        storage.close();

        StorageException e = assertThrows(StorageException.class, staged::commit);

        assertEquals("Can't save file for id '1'", e.getMessage());
        assertInstanceOf(IOException.class, e.getCause());
        staged.discard();
        assertEquals(Map.of(), contents(tempDir.resolve("pack")));
    }

    @Test
    void theFormatIsKept() throws Exception {
        opened(tempDir).close();
        Properties properties = StorageLayout.load(tempDir);

        assertEquals(Map.of("packFormat", "1", "largeFiles", "false"), properties);
    }

    @Test
    void theRootOfAnotherStorageIsRefused() throws Exception {
        FileStorage files = new FileStorage();
        files.setRootDirectory(tempDir.toString());
        files.init();

        assertEquals("The storage in " + tempDir + " is not a PackStorage of format 1, see its storage.properties",
                refusal(storage(tempDir)));
        assertFalse(names(tempDir).contains("storage.lock"), "nothing is written there");

        Path pack = tempDir.resolve("pack");
        opened(pack).close();
        FileStorage wrong = new FileStorage();
        wrong.setRootDirectory(pack.toString());
        assertThrows(StorageException.class, wrong::init);
        RecordStorage records = new RecordStorage();
        records.setRootDirectory(pack.toString());
        assertThrows(StorageException.class, records::init);
    }

    @Test
    void segmentsWithoutTheirFormatAreRefused() throws Exception {
        opened(tempDir).close();
        Files.delete(tempDir.resolve("storage.properties"));

        assertTrue(refusal(storage(tempDir)).contains("holds files of another storage, like 000001."));
    }

    @Test
    void theFormatOfALaterVersionIsRefused() throws Exception {
        Files.write(tempDir.resolve("storage.properties"),
                "packFormat=2\nlargeFiles=false\n".getBytes(StandardCharsets.UTF_8));

        assertEquals("The storage in " + tempDir + " is not a PackStorage of format 1, see its storage.properties",
                refusal(storage(tempDir)));
    }

    /**
     * Without it the larger files would seem to be gone.
     */
    @Test
    void theStorageOfTheLargerFilesIsNotForgotten() throws Exception {
        opened(tempDir).close();
        PackStorage storage = storage(tempDir);
        storage.setLargeStorage(new MemoryStorage());
        storage.init();
        storage.close();
        assertEquals("true", StorageLayout.load(tempDir).getProperty("largeFiles"));

        assertEquals("The storage in " + tempDir + " keeps its larger files in another storage (see "
                + "storage.properties): set it as the largeStorage", refusal(storage(tempDir)));

        storage.init();
        storage.close();
    }

    @Test
    void anUnreadableFormatIsAFailure() throws Exception {
        Files.createDirectory(tempDir.resolve("storage.properties"));

        StorageException e = assertThrows(StorageException.class, () -> storage(tempDir).init());

        assertEquals("Can't open the storage in " + tempDir, e.getMessage());
        assertInstanceOf(IOException.class, e.getCause());
    }

    @Test
    void anExistingStorageKeepsItsFormatFile() throws Exception {
        opened(tempDir).close();
        Path file = tempDir.resolve("storage.properties");
        byte[] kept = Files.readAllBytes(file);
        Files.write(file, new String(kept, StandardCharsets.UTF_8).concat("# mine\n").getBytes(StandardCharsets.UTF_8));

        opened(tempDir).close();

        assertTrue(Files.readString(file).endsWith("# mine\n"));
        assertEquals(Set.of("storage.properties", "storage.lock", "000001.pack", "000001.idx"), names(tempDir));
    }
}
