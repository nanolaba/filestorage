package com.nanolaba.filestorage.fallback;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.gzip.GzipProxyStorage;
import com.nanolaba.filestorage.plain.FileStorage;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.stream.Stream;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.fallback.FallbackMemoryStorageTest.fallback;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The contract while plain files move to gzip, and the move itself.
 */
public class FallbackGzipOverFilesTest extends AbstractStorageTest<FallbackStorage> {

    private FileStorage previous;

    @Override
    protected boolean tracksStatistics() {
        return false; // the FileStorages are set up without statistics, as by default
    }

    @Override
    protected boolean readsTails() {
        return false; // a GzipProxyStorage doesn't
    }

    @Override
    protected FallbackStorage createStorage(Path dir) throws Exception {
        previous = files(dir.resolve("plain"), "dt");
        return fallback(gzip(dir.resolve("gzip")), previous);
    }

    static GzipProxyStorage gzip(Path root) throws Exception {
        GzipProxyStorage storage = new GzipProxyStorage();
        storage.setOriginalStorage(files(root, "gz"));
        storage.init();
        return storage;
    }

    static FileStorage files(Path root, String extension) throws Exception {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(root.toString());
        storage.setDatafileExtension(extension);
        storage.setSyncOnSave(false); // most of the time of a save; FileStorageDurabilityTest checks it
        storage.init();
        return storage;
    }

    private long dataFiles(String directory, String extension) throws Exception {
        try (Stream<Path> files = Files.walk(tempDir.resolve(directory))) {
            return files.filter(file -> file.toString().endsWith(extension)).count();
        }
    }

    @Test
    void theFilesMoveToTheNewRoot() throws Exception {
        for (long id = 0; id < 50; id++) {
            previous.save(id * 1001, bytes("file " + id));
        }
        previous.save(-7L, bytes(""));

        assertEquals(51L, storage.migrate());

        assertEquals(0L, dataFiles("plain", ".dt"));
        assertEquals(51L, dataFiles("gzip", ".gz"));
        for (long id = 0; id < 50; id++) {
            assertEquals("file " + id, text(storage.getPrimary().readAsStream(id * 1001)));
            assertEquals(("file " + id).length(), storage.size(id * 1001));
        }
        assertTrue(storage.isExists(-7L));
    }

    /**
     * Every file is saved, replaced, read or deleted by several threads while two of them move the files.
     */
    @Test
    void theApplicationWorksWhileTheFilesMove() throws Exception {
        int files = 400;
        for (long id = 0; id < files; id++) {
            previous.save(id, bytes("old " + id));
        }

        inParallel(8, thread -> {
            if (thread < 2) {
                storage.migrate();
                return;
            }
            for (long id = files - 1; id >= 0; id--) {
                if (id % 4 == 0) {
                    storage.save(id, bytes("new " + id));
                    assertEquals("new " + id, text(storage.readAsStream(id)));
                } else if (id % 4 == 1) {
                    storage.delete(id);
                } else {
                    assertEquals("old " + id, text(storage.readAsStream(id)));
                    assertEquals(("old " + id).length(), storage.size(id));
                    assertTrue(storage.isExists(id));
                }
            }
        });

        assertEquals(0L, dataFiles("plain", ".dt"));
        for (long id = 0; id < files; id++) {
            if (id % 4 == 1) {
                assertEquals(false, storage.isExists(id));
            } else {
                assertEquals((id % 4 == 0 ? "new " : "old ") + id, text(storage.readAsStream(id)));
            }
        }
    }
}
