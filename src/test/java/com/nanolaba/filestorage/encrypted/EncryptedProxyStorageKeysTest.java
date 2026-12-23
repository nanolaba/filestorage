package com.nanolaba.filestorage.encrypted;

import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;
import com.nanolaba.filestorage.memory.MemoryStorage;
import com.nanolaba.filestorage.util.FileByFile;
import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.encrypted.ByTheBook.KEY;
import static com.nanolaba.filestorage.encrypted.ByTheBook.OTHER_KEY;
import static com.nanolaba.filestorage.encrypted.EncryptedMemoryStorageTest.encrypted;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The settings of an {@link EncryptedProxyStorage} and the change of its key.
 */
class EncryptedProxyStorageKeysTest {

    private final MemoryStorage original = new MemoryStorage();

    private static EncryptedProxyStorage rotated(IStorage original) {
        EncryptedProxyStorage storage = new EncryptedProxyStorage();
        storage.setOriginalStorage(original);
        storage.setKey(OTHER_KEY);
        storage.setPreviousKeys(List.of(KEY));
        storage.init();
        return storage;
    }

    private byte[] stored(long id) throws Exception {
        return original.readAsStream(id).readAllBytes();
    }

    @Test
    void theOriginalStorageAndTheKeyAreRequired() {
        EncryptedProxyStorage storage = new EncryptedProxyStorage();
        assertEquals("The original storage is not set",
                assertThrows(IllegalStateException.class, storage::init).getMessage());
        storage.setOriginalStorage(original);
        assertEquals("The key is not set", assertThrows(IllegalStateException.class, storage::init).getMessage());
        assertThrows(IllegalArgumentException.class, () -> storage.setKey("secret"));
        assertThrows(IllegalArgumentException.class, () -> storage.setPreviousKeys(List.of(KEY, "secret")));
    }

    /**
     * It must never store a file unencrypted because init() was forgotten, and it closes the input as every failed
     * save does.
     */
    @Test
    void nothingWorksBeforeInit() {
        EncryptedProxyStorage storage = new EncryptedProxyStorage();
        storage.setOriginalStorage(original);
        storage.setKey(KEY);
        List<String> closed = new ArrayList<>();
        class Input extends ByteArrayInputStream {
            private Input() {
                super(new byte[1]);
            }

            @Override
            public void close() throws IOException {
                closed.add("close");
                throw new IOException("can't close");
            }
        }

        for (Executable call : new Executable[]{() -> storage.save(1L, new Input()),
                () -> storage.stage(1L, new Input()), () -> storage.write(1L, out -> out.write(1)),
                () -> storage.readAsStream(1L), () -> storage.read(1L, null), () -> storage.readTail(1L, 1),
                () -> storage.size(1L), () -> storage.isExists(1L), () -> storage.delete(1L),
                () -> storage.forEachId(id -> {
                }), storage::rebuild, storage::getStorageInfo, storage::reencrypt}) {
            assertEquals("EncryptedProxyStorage.init() was not called",
                    assertThrows(IllegalStateException.class, call).getMessage());
        }
        assertEquals(List.of("close", "close"), closed);
        assertEquals("can't close", assertThrows(IllegalStateException.class,
                () -> storage.save(1L, new Input())).getSuppressed()[0].getMessage());
    }

    @Test
    void aSaveWithoutAnIdClosesTheInput() {
        EncryptedProxyStorage storage = encrypted(original);
        boolean[] closed = new boolean[1];
        InputStream in = new ByteArrayInputStream(new byte[1]) {
            @Override
            public void close() {
                closed[0] = true;
            }
        };

        assertEquals("id", assertThrows(NullPointerException.class, () -> storage.save(null, in)).getMessage());
        assertEquals(true, closed[0]);
        closed[0] = false;
        assertEquals("id", assertThrows(NullPointerException.class, () -> storage.stage(null, in)).getMessage());
        assertEquals(true, closed[0]);
        assertEquals("id", assertThrows(NullPointerException.class,
                () -> storage.write(null, out -> out.write(1))).getMessage());
        assertEquals("id", assertThrows(NullPointerException.class, () -> storage.delete(null)).getMessage());
    }

    @Test
    void aNegativeTailIsRefused() throws Exception {
        EncryptedProxyStorage storage = encrypted(original);
        storage.save(1L, bytes("123"));

        assertEquals("The number of bytes must not be negative: -1", assertThrows(IllegalArgumentException.class,
                () -> storage.readTail(1L, -1)).getMessage());
    }

    @Test
    void filesOfAPreviousKeyAreReadAndNewOnesTakeTheCurrentKey() throws Exception {
        encrypted(original).save(1L, bytes("old key"));

        EncryptedProxyStorage storage = rotated(original);
        storage.save(2L, bytes("new key"));

        assertEquals("old key", text(storage.readAsStream(1L)));
        assertEquals("old key", new String(storage.readTail(1L, 100).bytes(), "UTF-8"));
        assertArrayEquals("new key".getBytes(), ByTheBook.decrypt(stored(2L), OTHER_KEY, 2L));
        assertEquals("The file for id '2' is encrypted with the key " + EncryptionKey.parse(OTHER_KEY).id()
                + ", which is not set", assertThrows(StorageException.class,
                () -> encrypted(original).readAsStream(2L)).getMessage());
    }

    @Test
    void theKeysAreThoseSetBeforeInit() throws Exception {
        EncryptedProxyStorage storage = encrypted(original);
        storage.setKey(OTHER_KEY);
        storage.save(1L, bytes("123"));

        assertArrayEquals("123".getBytes(), ByTheBook.decrypt(stored(1L), KEY, 1L));
    }

    @Test
    void reencryptingChangesTheKeyOfEveryFile() throws Exception {
        EncryptedProxyStorage before = encrypted(original);
        for (long id = 1; id <= 3; id++) {
            before.save(id, bytes("file " + id));
        }
        EncryptedProxyStorage storage = rotated(original);
        storage.save(4L, bytes("file 4"));
        byte[] current = stored(4L);

        List<LogEntry> entries;
        try (MemoryLogger memory = MemoryLogger.capture()) {
            assertEquals(3L, storage.reencrypt());
            entries = memory.getEntries(FileByFile.class);
        }

        for (long id = 1; id <= 4; id++) {
            assertArrayEquals(("file " + id).getBytes(), ByTheBook.decrypt(stored(id), OTHER_KEY, id));
        }
        assertArrayEquals(current, stored(4L), "a file of the current key is left alone");
        assertEquals("The re-encryption is complete: 3 files encrypted again", entries.get(0).getFormattedMessage());
        assertEquals(0L, storage.reencrypt());
    }

    @Test
    void aFileThatCantBeReencryptedStaysAndTheOthersGoOn() throws Exception {
        EncryptedProxyStorage before = encrypted(original);
        for (long id = 1; id <= 4; id++) {
            before.save(id, bytes("file " + id));
        }
        byte[] damaged = stored(2L);
        damaged[50] ^= 1;
        original.save(2L, new ByteArrayInputStream(damaged));
        original.save(3L, bytes("not encrypted"));

        StorageException e = assertThrows(StorageException.class, () -> rotated(original).reencrypt());

        assertEquals("The re-encryption is not complete: 2 files encrypted again, 2 failed and stay as they are, see "
                + "the log", e.getMessage());
        assertArrayEquals(damaged, stored(2L));
        assertEquals("not encrypted", text(original.readAsStream(3L)));
        assertArrayEquals("file 4".getBytes(), ByTheBook.decrypt(stored(4L), OTHER_KEY, 4L));
        assertThrows(StorageFileDamagedException.class, () -> rotated(original).readAsStream(2L));
    }

    @Test
    void aFileDeletedSinceItWasListedIsNoFailure() throws Exception {
        MemoryStorage original = new MemoryStorage() {
            @Override
            public void forEachId(IdAction action) throws StorageException {
                action.accept(7L);
                super.forEachId(action);
            }
        };
        encrypted(original).save(1L, bytes("file"));

        assertEquals(1L, rotated(original).reencrypt());
    }

    @Test
    void aFileOfTheCurrentKeyIsClosed() throws Exception {
        List<String> closed = new ArrayList<>();
        MemoryStorage original = new MemoryStorage() {
            @Override
            public InputStream readAsStream(Long id) throws StorageException {
                return new java.io.FilterInputStream(super.readAsStream(id)) {
                    @Override
                    public void close() throws IOException {
                        closed.add("close");
                        if (id == 2L) {
                            throw new IOException("can't close");
                        }
                    }
                };
            }
        };
        EncryptedProxyStorage storage = encrypted(original);
        storage.save(1L, bytes("file"));
        assertEquals(0L, storage.reencrypt());
        assertEquals(1, closed.size());

        storage.save(2L, bytes("file"));
        StorageException e = assertThrows(StorageException.class, storage::reencrypt);
        assertEquals("Can't read file for id '2'", e.getCause().getMessage());
        assertEquals("can't close", e.getCause().getCause().getMessage());
    }

    /**
     * Otherwise the old version, encrypted again, could overwrite the new one, and a deleted file could come back.
     */
    @Test
    void aChangeOfTheFileBeingReencryptedWaits() throws Exception {
        for (String change : new String[]{"save", "write", "commit", "delete"}) {
            EncryptedProxyStorage[] opened = new EncryptedProxyStorage[1];
            List<CompletableFuture<Void>> changes = new ArrayList<>();
            MemoryStorage original = new MemoryStorage() {
                @Override
                public SaveResult save(Long id, InputStream in) throws StorageException {
                    if (opened[0] != null && changes.isEmpty()) {
                        changes.add(CompletableFuture.runAsync(() -> change(opened[0], change)));
                        assertThrows(TimeoutException.class, () -> changes.get(0).get(200, TimeUnit.MILLISECONDS),
                                change + " doesn't wait");
                    }
                    return super.save(id, in);
                }
            };
            encrypted(original).save(1L, bytes("old"));
            opened[0] = rotated(original);

            opened[0].reencrypt();
            changes.get(0).get(10, TimeUnit.SECONDS);

            assertEquals(!change.equals("delete"), opened[0].isExists(1L), change);
            if (opened[0].isExists(1L)) {
                assertEquals("new", text(opened[0].readAsStream(1L)), change);
            }
        }
    }

    private static void change(EncryptedProxyStorage storage, String change) {
        try {
            switch (change) {
                case "save" -> storage.save(1L, bytes("new"));
                case "write" -> storage.write(1L, out -> out.write(new byte[]{'n', 'e', 'w'}));
                case "commit" -> storage.stage(1L, bytes("new")).commit();
                default -> storage.delete(1L);
            }
        } catch (StorageException e) {
            throw new AssertionError(e);
        }
    }

    @Test
    void aStorageOfTheSameFilesIsFoundUnderTheEncryption() throws Exception {
        com.nanolaba.filestorage.fallback.FallbackStorage moving =
                new com.nanolaba.filestorage.fallback.FallbackStorage();
        moving.setPrimary(encrypted(original));
        moving.setPrevious(original);

        assertThrows(StorageException.class, moving::init);
        assertFalse(original.isExists(1L));
    }
}
