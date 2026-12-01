package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.TestStreams.BrokenInputStream;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.nanolaba.filestorage.TestStreams.KB;
import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class FileStorageTest extends AbstractStorageTest<FileStorage> {

    @Override
    protected FileStorage createStorage(Path dir) throws Exception {
        return fileStorage(dir);
    }

    static FileStorage fileStorage(Path dir) throws Exception {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(dir.toString());
        storage.init();
        return storage;
    }

    /**
     * Storages written by every earlier version must stay readable: the layout is the on-disk format.
     */
    @Test
    void filesAreLaidOutByGroupsOfDigits() throws Exception {
        storage.save(1234567L, bytes("a"));
        storage.save(5L, bytes("b"));

        assertEquals("a", Files.readString(tempDir.resolve("123/456/7.dt")));
        assertEquals("b", Files.readString(tempDir.resolve("5.dt")));
    }

    @Test
    void storageWrittenByEarlierVersionsIsRead() throws Exception {
        Files.createDirectories(tempDir.resolve("123"));
        Files.writeString(tempDir.resolve("123/4.dt"), "old");
        Files.writeString(tempDir.resolve("info.properties"),
                "#\n#Tue Mar 03 10:00:00 MSK 2020\nlastUpdate=03.03.2020 10\\:00\\:00\nsize=1\ntotalsize=3\n");

        FileStorage storage = fileStorage(tempDir);

        assertEquals("old", text(storage.readAsStream(1234L)));
        assertEquals(1L, storage.getStorageInfo().getFileCount());
        assertEquals(3L, storage.getStorageInfo().getTotalSize());
    }

    @Test
    void failedSaveKeepsThePreviousVersion() throws Exception {
        storage.save(1L, bytes("version 1"));

        assertThrows(StorageException.class, () -> storage.save(1L, new BrokenInputStream(100 * KB)));

        assertEquals("version 1", text(storage.readAsStream(1L)));
        assertEquals(List.of("1.dt"), filesIn(tempDir));
        assertEquals(1L, storage.getStorageInfo().getFileCount());
        assertEquals(9L, storage.getStorageInfo().getTotalSize());
    }

    @Test
    void failedSaveOfANewFileLeavesNothing() throws Exception {
        BrokenInputStream in = new BrokenInputStream(100 * KB);

        assertThrows(StorageException.class, () -> storage.save(1L, in));

        assertTrue(in.isClosed());
        assertFalse(storage.isExists(1L));
        assertEquals(List.of(), filesIn(tempDir));
        assertEquals(0L, storage.getStorageInfo().getFileCount());
    }

    @Test
    void storageInfoTracksSavesReplacementsAndDeletes() throws Exception {
        storage.save(1L, bytes("12345"));
        storage.save(1L, bytes("12"));
        storage.save(2L, bytes("123"));

        IStorageInfo info = storage.getStorageInfo();
        assertEquals(2L, info.getFileCount());
        assertEquals(5L, info.getTotalSize());

        storage.delete(2L);

        assertEquals(1L, info.getFileCount());
        assertEquals(2L, info.getTotalSize());
    }

    @Test
    void storageInfoSurvivesARestart() throws Exception {
        storage.save(1L, bytes("12345"));
        storage.save(2L, bytes("123"));

        IStorageInfo info = fileStorage(tempDir).getStorageInfo();

        assertEquals(2L, info.getFileCount());
        assertEquals(8L, info.getTotalSize());
    }

    @Test
    void concurrentSavesKeepStorageInfoExact() throws Exception {
        inParallel(2000, id -> storage.save(id, bytes("123")));

        assertEquals(2000L, storage.getStorageInfo().getFileCount());
        assertEquals(6000L, storage.getStorageInfo().getTotalSize());
        assertEquals(2000L, fileStorage(tempDir).getStorageInfo().getFileCount(), "the saved count");
    }

    @Test
    void concurrentReplacementsAndDeletesKeepStorageInfoExact() throws Exception {
        inParallel(3000, i -> {
            if (i % 5 == 0) {
                storage.delete(1L);
            } else {
                storage.save(1L, bytes("x".repeat((int) (i % 7) * 10)));
            }
        });

        IStorageInfo info = storage.getStorageInfo();
        assertEquals(storage.isExists(1L) ? 1L : 0L, info.getFileCount());
        assertEquals(storage.size(1L), info.getTotalSize());
    }

    @Test
    void saveSucceedsWhenTheStatisticsCantBeWritten() throws Exception {
        Files.createDirectory(tempDir.resolve("info.properties"));

        storage.save(1L, bytes("123"));

        assertEquals("123", text(storage.readAsStream(1L)));
        assertEquals(1L, storage.getStorageInfo().getFileCount());
    }

    @Test
    void saveFailsBeforeReplacingTheFileWhenTheInputCantBeClosed() throws Exception {
        storage.save(1L, bytes("version 1"));
        InputStream unclosable = new ByteArrayInputStream("version 2".getBytes()) {
            @Override
            public void close() throws IOException {
                throw new IOException("close failed");
            }
        };

        assertThrows(StorageException.class, () -> storage.save(1L, unclosable));

        assertEquals("version 1", text(storage.readAsStream(1L)));
    }

    @Test
    void bufferSizeMustBePositive() {
        assertThrows(IllegalArgumentException.class, () -> storage.setBufferSize(0));
    }

    @Test
    void concurrentReplacementsOfAFileLeaveOneCompleteVersion() throws Exception {
        int size = 256 * KB;

        inParallel(200, i -> storage.save(1L, new ByteArrayInputStream(filled(size, (byte) (i % 8)))));

        byte[] stored;
        try (InputStream in = storage.readAsStream(1L)) {
            stored = in.readAllBytes();
        }
        assertEquals(size, stored.length);
        assertTrue(Arrays.equals(stored, filled(size, stored[0])), "the file mixes several versions");
        assertEquals(List.of("1.dt"), filesIn(tempDir));
    }

    @Test
    void readersSeeACompleteVersionWhileTheFileIsReplaced() throws Exception {
        int size = 256 * KB;
        storage.save(1L, new ByteArrayInputStream(filled(size, (byte) 0)));

        inParallel(400, i -> {
            if (i % 2 == 0) {
                storage.save(1L, new ByteArrayInputStream(filled(size, (byte) (i % 8))));
            } else {
                byte[] read;
                try (InputStream in = storage.readAsStream(1L)) {
                    read = in.readAllBytes();
                }
                assertEquals(size, read.length);
                assertTrue(Arrays.equals(read, filled(size, read[0])), "the file mixes several versions");
            }
        });
    }

    @Test
    void rebuildRecountsTheDataFiles() throws Exception {
        storage.save(1L, bytes("1"));
        storage.save(22L, bytes("22"));
        storage.save(3333L, bytes("333"));
        Files.writeString(tempDir.resolve("notes.txt"), "not a data file");
        Files.writeString(tempDir.resolve("info.properties"), "size=100\ntotalsize=100\n");

        FileStorage storage = fileStorage(tempDir);
        storage.rebuild();

        assertEquals(3L, storage.getStorageInfo().getFileCount());
        assertEquals(6L, storage.getStorageInfo().getTotalSize());
        assertEquals(3L, fileStorage(tempDir).getStorageInfo().getFileCount(), "the saved count");
    }

    @Test
    void rebuildOfAnEmptyStorageResetsTheCounts() throws Exception {
        Files.writeString(tempDir.resolve("info.properties"), "size=10\ntotalsize=100\n");

        fileStorage(tempDir).rebuild();

        IStorageInfo info = fileStorage(tempDir).getStorageInfo();
        assertEquals(0L, info.getFileCount());
        assertEquals(0L, info.getTotalSize());
    }

    private static byte[] filled(int size, byte value) {
        byte[] bytes = new byte[size];
        Arrays.fill(bytes, value);
        return bytes;
    }

    /**
     * The files of the storage but its statistics.
     */
    private static List<String> filesIn(Path dir) throws IOException {
        try (Stream<Path> files = Files.walk(dir)) {
            return files.filter(Files::isRegularFile)
                    .filter(p -> !p.getFileName().toString().equals("info.properties"))
                    .map(p -> dir.relativize(p).toString().replace('\\', '/'))
                    .sorted()
                    .collect(Collectors.toList());
        }
    }
}
