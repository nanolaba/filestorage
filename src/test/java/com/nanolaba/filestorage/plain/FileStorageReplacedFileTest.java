package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StorageFileNotFoundException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.AccessDeniedException;
import java.nio.file.FileSystemException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Reading a file at the moment a save replaces it. Windows then doesn't find the name for a few milliseconds, or
 * refuses it; here the test holds the lock of the id and takes the file away meanwhile, so this happens at will and on
 * every system.
 */
class FileStorageReplacedFileTest {

    @TempDir
    Path tempDir;

    private FileStorage storage;
    private Path file;

    @BeforeEach
    void setUp() throws Exception {
        storage = new FileStorage();
        storage.setRootDirectory(tempDir.toString());
        storage.setSyncOnSave(false);
        storage.init();
        storage.windows = true;
        save("content");
        file = tempDir.resolve("1.dt");
    }

    @Test
    void readAsStreamFindsAFileThatIsBeingReplaced() throws Exception {
        assertEquals("content", whileTheFileIsReplaced(() -> {
            try (InputStream in = storage.readAsStream(1L)) {
                return new String(in.readAllBytes(), StandardCharsets.UTF_8);
            }
        }));
    }

    @Test
    void readFindsAFileThatIsBeingReplaced() throws Exception {
        assertEquals("content", whileTheFileIsReplaced(() -> {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            storage.read(1L, out);
            return out.toString(StandardCharsets.UTF_8);
        }));
    }

    @Test
    void readTailFindsAFileThatIsBeingReplaced() throws Exception {
        assertEquals("tent", whileTheFileIsReplaced(() ->
                new String(storage.readTail(1L, 4).bytes(), StandardCharsets.UTF_8)));
    }

    @Test
    void sizeOfAFileThatIsBeingReplacedIsNotZero() throws Exception {
        assertEquals(7L, whileTheFileIsReplaced(() -> storage.size(1L)));
    }

    @Test
    void aFileThatIsBeingReplacedExists() throws Exception {
        assertTrue(whileTheFileIsReplaced(() -> storage.isExists(1L)));
    }

    @Test
    void aFileThatIsNotThereIsStillMissing() throws Exception {
        Files.delete(file);

        assertThrows(StorageFileNotFoundException.class, () -> storage.readAsStream(1L));
        assertThrows(StorageFileNotFoundException.class, () -> storage.readTail(1L, 4));
        assertEquals(0L, storage.size(1L));
        assertFalse(storage.isExists(1L));
    }

    @Test
    void aRefusedFileIsTriedUntilItIsGiven() throws Exception {
        int[] looks = new int[1];

        String content = storage.look(1L, path -> {
            assertEquals(file, path);
            if (looks[0]++ < 3) {
                throw new AccessDeniedException(path.toString());
            }
            return Files.readString(path);
        });

        assertEquals("content", content);
        assertEquals(4, looks[0]);
    }

    /**
     * Where a rename is atomic, a file that is missing or refused stays so.
     */
    @Test
    void onOtherSystemsAFileIsLookedForOnce() {
        storage.windows = false;
        for (FileSystemException failure : List.of(new NoSuchFileException("1"), new AccessDeniedException("1"))) {
            int[] looks = new int[1];

            assertSame(failure, assertThrows(IOException.class, () -> storage.look(1L, path -> {
                looks[0]++;
                throw failure;
            })));

            assertEquals(1, looks[0]);
        }
    }

    /**
     * The rename takes the lock of the id, or the second look of a reader would mean nothing.
     */
    @Test
    void aSaveReplacesTheFileUnderTheLockOfItsId() throws Exception {
        FutureTask<Void> save = new FutureTask<>(() -> {
            save("new content");
            return null;
        });

        storage.locks.withLock(1L, () -> {
            startAndWaitForTheLock(save);
            assertEquals("content", Files.readString(file));
            return null;
        });

        save.get(10, TimeUnit.SECONDS);
        assertEquals("new content", Files.readString(file));
    }

    /**
     * Runs the reading while the file is away and somebody holds the lock of its id, as during a rename on Windows.
     */
    private <T> T whileTheFileIsReplaced(Callable<T> reading) throws Exception {
        FutureTask<T> reader = new FutureTask<>(reading);
        Path away = tempDir.resolve("away");
        Files.move(file, away);

        storage.locks.withLock(1L, () -> {
            startAndWaitForTheLock(reader);
            Files.move(away, file);
            return null;
        });

        return reader.get(10, TimeUnit.SECONDS);
    }

    /**
     * Returns once the task waits for the lock, or is over without having asked for it.
     */
    private static void startAndWaitForTheLock(FutureTask<?> task) throws InterruptedException {
        Thread thread = new Thread(task);
        thread.start();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (thread.getState() != Thread.State.WAITING && thread.isAlive()) {
            assertTrue(System.nanoTime() < deadline, "the task neither waits for the lock nor ends");
            Thread.sleep(1);
        }
    }

    private void save(String content) throws Exception {
        storage.save(1L, new ByteArrayInputStream(content.getBytes(StandardCharsets.UTF_8)));
    }
}
