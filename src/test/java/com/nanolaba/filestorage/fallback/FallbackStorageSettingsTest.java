package com.nanolaba.filestorage.fallback;

import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.gzip.GzipProxyStorage;
import com.nanolaba.filestorage.memory.MemoryStorage;
import com.nanolaba.filestorage.plain.DeduplicatingStorage;
import com.nanolaba.filestorage.plain.FileStorage;
import com.nanolaba.filestorage.plain.PackStorage;
import com.nanolaba.filestorage.plain.RecordStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.fallback.FallbackGzipOverFilesTest.files;
import static com.nanolaba.filestorage.fallback.FallbackGzipOverFilesTest.gzip;
import static com.nanolaba.filestorage.fallback.FallbackMemoryStorageTest.fallback;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Which pairs of storages a {@link FallbackStorage} accepts. Over one place it would delete every file it saves.
 */
class FallbackStorageSettingsTest {

    @TempDir
    Path tempDir;

    private static GzipProxyStorage gzipOver(IStorage original) {
        GzipProxyStorage storage = new GzipProxyStorage();
        storage.setOriginalStorage(original);
        return storage;
    }

    private static RecordStorage records(Path root) throws Exception {
        RecordStorage storage = new RecordStorage();
        storage.setRootDirectory(root.toString());
        storage.init();
        return storage;
    }

    @Test
    void theStoragesAreKept() {
        FallbackStorage storage = new FallbackStorage();
        assertNull(storage.getPrimary());
        assertNull(storage.getPrevious());
        MemoryStorage primary = new MemoryStorage();
        MemoryStorage previous = new MemoryStorage();

        storage.setPrimary(primary);
        storage.setPrevious(previous);

        assertSame(primary, storage.getPrimary());
        assertSame(previous, storage.getPrevious());
    }

    @Test
    void bothStoragesAreRequired() {
        FallbackStorage storage = new FallbackStorage();
        storage.setPrevious(new MemoryStorage());
        assertEquals("The primary storage is not set",
                assertThrows(IllegalStateException.class, storage::init).getMessage());

        FallbackStorage other = new FallbackStorage();
        other.setPrimary(new MemoryStorage());
        assertEquals("The previous storage is not set",
                assertThrows(IllegalStateException.class, other::init).getMessage());
    }

    @Test
    void aStorageIsUsedOnlyAfterInit() {
        FallbackStorage storage = new FallbackStorage();
        storage.setPrimary(new MemoryStorage());
        storage.setPrevious(new MemoryStorage());

        for (Executable use : List.<Executable>of(
                () -> storage.save(1L, bytes("1")),
                () -> storage.write(1L, out -> out.write(1)),
                () -> storage.stage(1L, bytes("1")),
                () -> storage.readAsStream(1L),
                () -> storage.size(1L),
                () -> storage.isExists(1L),
                () -> storage.delete(1L),
                () -> storage.forEachId(id -> { }),
                storage::rebuild,
                storage::migrate,
                storage::getStorageInfo)) {
            assertEquals("FallbackStorage.init() was not called",
                    assertThrows(IllegalStateException.class, use).getMessage());
        }
    }

    @Test
    void theStoragesOfAnOpenStorageDoNotChange() throws Exception {
        MemoryStorage primary = new MemoryStorage();
        FallbackStorage storage = fallback(primary, new MemoryStorage());

        storage.setPrimary(new MemoryStorage());
        storage.save(1L, bytes("1"));

        assertEquals("1", text(primary.readAsStream(1L)));
    }

    private static void refused(IStorage primary, IStorage previous) {
        StorageException e = assertThrows(StorageException.class, () -> fallback(primary, previous));
        assertEquals("The primary and the previous storage keep their files in the same place: every saved file would "
                + "be deleted as its own previous version", e.getMessage());
    }

    @Test
    void oneStorageOnBothSidesIsRefused() throws Exception {
        MemoryStorage memory = new MemoryStorage();
        FallbackStorage nested = fallback(new MemoryStorage(), memory);

        refused(memory, memory);
        refused(gzipOver(memory), memory);
        refused(memory, gzipOver(gzipOver(memory)));
        refused(memory, nested);
        refused(fallback(memory, new MemoryStorage()), memory);
    }

    /**
     * The mistake to expect: gzip switched on over the directory of the plain files, with their extension.
     */
    @Test
    void twoStoragesOfOneRootAreRefused() throws Exception {
        Path root = tempDir.resolve("root");
        Path sameRoot = Files.createDirectory(tempDir.resolve("other")).resolve("../root");

        refused(files(root, "dt"), files(sameRoot, "dt"));
        refused(gzipOver(files(root, "dt")), files(root, "dt"));
        refused(records(tempDir.resolve("records")), records(tempDir.resolve("records")));
        refused(deduplicating(tempDir.resolve("contents"), null), deduplicating(tempDir.resolve("contents"), null));
    }

    /**
     * Its larger files are part of it: with the old storage as the storage of the larger files, a save there would be
     * deleted as its own previous version.
     */
    @Test
    void theLargerFilesOfAPackStorageOnTheOtherSideAreRefused() throws Exception {
        FileStorage files = files(tempDir.resolve("files"), "dt");
        try (PackStorage pack = new PackStorage(); PackStorage alone = new PackStorage()) {
            pack.setRootDirectory(tempDir.resolve("pack").toString());
            pack.setLargeStorage(gzipOver(files));
            pack.init();
            alone.setRootDirectory(tempDir.resolve("alone").toString());
            alone.init();

            refused(pack, files);
            refused(files(tempDir.resolve("files"), "dt"), pack);
            refused(pack, pack);
            refused(files(tempDir.resolve("alone/../files"), "dt"), pack);
            fallback(pack, alone);
            fallback(alone, files);

            FileStorage sameRoot = new FileStorage();
            sameRoot.setRootDirectory(tempDir.resolve("alone").toString());
            refused(alone, sameRoot);
        }
    }

    /**
     * A save would delete its own reference as the previous version.
     */
    @Test
    void aStorageOfReferencesOnTheOtherSideIsRefused() throws Exception {
        MemoryStorage references = new MemoryStorage();
        RecordStorage records = records(tempDir.resolve("records"));

        refused(deduplicating(tempDir.resolve("a"), references), references);
        refused(records, deduplicating(tempDir.resolve("b"), records(tempDir.resolve("records"))));
    }

    private static DeduplicatingStorage deduplicating(Path root, IStorage references) throws Exception {
        DeduplicatingStorage storage = new DeduplicatingStorage();
        storage.setRootDirectory(root.toString());
        storage.setReferences(references);
        storage.init();
        return storage;
    }

    @Test
    void differentRootsAreAccepted() throws Exception {
        FileStorage plain = files(tempDir.resolve("root"), "dt");

        fallback(gzip(tempDir.resolve("gzip")), plain);
        fallback(records(tempDir.resolve("records")), plain);
        fallback(deduplicating(tempDir.resolve("contents"), null), plain);
        fallback(files(tempDir.resolve("root/nested"), "dt"), plain);
        fallback(new MemoryStorage(), plain);
        fallback(plain, new MemoryStorage());
    }

    /**
     * Its own message says better what is wrong with it.
     */
    @Test
    void aStorageWithoutARootFailsByItself() throws Exception {
        FallbackStorage storage = fallback(new FileStorage(), new RecordStorage());

        assertEquals("FileStorage.init() was not called",
                assertThrows(IllegalStateException.class, () -> storage.save(1L, bytes("1"))).getMessage());
    }

    @Test
    void theStoragesAreInitializedFirst() {
        FileStorage primary = new FileStorage();
        primary.setRootDirectory(tempDir.resolve("a").toString());
        FileStorage previous = new FileStorage();
        previous.setRootDirectory(tempDir.resolve("b").toString());

        StorageException e = assertThrows(StorageException.class, () -> fallback(primary, previous));

        assertEquals("Can't compare the root directories " + tempDir.resolve("a") + " and " + tempDir.resolve("b")
                + ": initialize the primary and the previous storage first", e.getMessage());
        assertInstanceOf(IOException.class, e.getCause());
    }
}
