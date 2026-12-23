package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.memory.MemoryStorage;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.plain.DeduplicatingStorageTest.contentFile;
import static com.nanolaba.filestorage.plain.DeduplicatingStorageTest.contents;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * What a {@link DeduplicatingStorage} forces to the disk and when: a reference must never be there before its content.
 */
class DeduplicatingStorageDurabilityTest {

    @TempDir
    Path tempDir;

    private final List<String> events = new ArrayList<>();

    private final class Recording extends DeduplicatingStorage {

        IOException fileFailure;

        Recording(boolean windows) throws Exception {
            directorySync = new DirectorySync() {
                @Override
                FileChannel open(Path directory) {
                    events.add("open " + (directory.equals(tempDir) ? "<root>"
                            : tempDir.relativize(directory).toString().replace(File.separatorChar, '/')));
                    return new RecordingChannel(events);
                }
            };
            directorySync.windows = windows;
            setRootDirectory(tempDir.toString());
            setReferences(new MemoryStorage() {
                @Override
                public SaveResult save(Long id, InputStream in) throws StorageException {
                    events.add("reference " + id);
                    return super.save(id, in);
                }
            });
            init();
        }

        @Override
        void forceFile(FileChannel channel) throws IOException {
            events.add("force a file of " + channel.size());
            if (fileFailure != null) {
                throw fileFailure;
            }
            super.forceFile(channel);
        }
    }

    private Recording recording(boolean windows) throws Exception {
        Recording storage = new Recording(windows);
        events.clear();
        return storage;
    }

    @Test
    void theDirectoriesOfANewStorageAreForced() throws Exception {
        new Recording(false);
        assertEquals(List.of("open <root>", "force true", "close"), events);
        events.clear();

        new Recording(false);
        assertEquals(List.of(), events);
    }

    @Test
    void theContentIsOnTheDiskBeforeItsReference() throws Exception {
        DeduplicatingStorage storage = recording(false);

        storage.save(1L, bytes("123"));

        assertEquals(List.of("force a file of 3",
                "open contents/a6/65", "force true", "close",
                "open contents/a6", "force true", "close",
                "open contents", "force true", "close",
                "reference 1"), events);
    }

    /**
     * The directories above hold no new name then.
     */
    @Test
    void aDirectoryIsForcedAloneTheNextTime() throws Exception {
        DeduplicatingStorage storage = recording(false);
        storage.save(1L, bytes("123"));
        Files.delete(contentFile(tempDir, "123"));
        events.clear();

        storage.save(1L, bytes("123"));

        assertEquals(List.of("force a file of 3", "open contents/a6/65", "force true", "close", "reference 1"), events);
    }

    /**
     * The content is on the disk already: a copy costs no more than its reference.
     */
    @Test
    void aCopyForcesItsReferenceOnly() throws Exception {
        DeduplicatingStorage storage = recording(false);
        storage.save(1L, bytes("123"));
        events.clear();

        storage.save(2L, bytes("123"));

        assertEquals(List.of("reference 2"), events);
    }

    @Test
    void aStagedFileIsForcedBeforeTheCommit() throws Exception {
        DeduplicatingStorage storage = recording(true);

        StagedSave staged = storage.stage(1L, bytes("123"));
        assertEquals(List.of("force a file of 3"), events);
        staged.commit();

        assertEquals(List.of("force a file of 3", "reference 1"), events);
    }

    /**
     * It was not forced when it was staged, since the content was there.
     */
    @Test
    void aStagedCopyIsForcedIfItsContentIsGone() throws Exception {
        DeduplicatingStorage storage = recording(true);
        storage.save(1L, bytes("123"));
        StagedSave staged = storage.stage(2L, bytes("123"));
        Files.delete(contentFile(tempDir, "123"));
        events.clear();

        staged.commit();

        assertEquals(List.of("force a file of 3", "reference 2"), events);
        assertEquals("123", text(storage.readAsStream(2L)));
    }

    @Test
    void withoutSyncNothingIsForced() throws Exception {
        DeduplicatingStorage storage = recording(false);
        storage.setSyncOnSave(false);
        storage.init();

        storage.save(1L, bytes("123"));

        assertEquals(List.of("reference 1"), events);
    }

    @Test
    void aFileThatCantBeForcedIsNotSaved() throws Exception {
        Recording storage = recording(false);
        storage.fileFailure = new IOException("disk failure");

        StorageException e = assertThrows(StorageException.class, () -> storage.save(1L, bytes("123")));

        assertEquals("Can't save file for id '1'", e.getMessage());
        assertSame(storage.fileFailure, e.getCause());
        assertFalse(storage.isExists(1L));
        assertEquals(List.of(), contents(tempDir));
    }

    @Test
    void theFileIsForcedWithItsMetadata() throws Exception {
        List<String> channel = new ArrayList<>();

        new DeduplicatingStorage().forceFile(new RecordingChannel(channel));

        assertEquals(List.of("force true"), channel);
    }

    /**
     * The references are forced like the contents.
     */
    @Test
    void theReferencesInsideAreSyncedAsTheStorageIs() throws Exception {
        for (boolean sync : new boolean[]{true, false}) {
            DeduplicatingStorage storage = new DeduplicatingStorage();
            storage.setRootDirectory(tempDir.resolve("own " + sync).toString());
            storage.setSyncOnSave(sync);
            storage.init();

            RecordStorage references = (RecordStorage) storage.references();
            assertEquals(sync, references.isSyncOnSave());
            assertEquals(128, references.getRecordSize());
            assertNull(storage.getReferences(), "the setting stays as it was");
        }
    }
}
