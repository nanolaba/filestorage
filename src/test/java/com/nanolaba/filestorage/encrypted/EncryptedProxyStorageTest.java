package com.nanolaba.filestorage.encrypted;

import com.nanolaba.filestorage.FileTail;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.TestStreams;
import com.nanolaba.filestorage.memory.MemoryStorage;
import com.nanolaba.filestorage.util.Sha256;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.encrypted.ByTheBook.CHUNK;
import static com.nanolaba.filestorage.encrypted.ByTheBook.HEADER;
import static com.nanolaba.filestorage.encrypted.ByTheBook.KEY;
import static com.nanolaba.filestorage.encrypted.EncryptedMemoryStorageTest.encrypted;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What an {@link EncryptedProxyStorage} stores, and what it does when that was changed.
 */
class EncryptedProxyStorageTest {

    private static final int STORED_CHUNK = CHUNK + 16;

    private final MemoryStorage original = new MemoryStorage();
    private final EncryptedProxyStorage storage = encrypted(original);

    private static byte[] content(int size) {
        byte[] content = new byte[size];
        new TestStreams.PseudoRandomInputStream(size, 7).read(content, 0, size);
        return content;
    }

    private byte[] stored(long id) throws Exception {
        try (InputStream in = original.readAsStream(id)) {
            return in.readAllBytes();
        }
    }

    private void store(long id, byte[] bytes) throws Exception {
        original.save(id, new ByteArrayInputStream(bytes));
    }

    /**
     * Written by the Python library cryptography after the description in the README. A change that can't read this
     * file can't read the files of the applications either.
     */
    @Test
    void aFileWrittenByAnotherProgramIsRead() throws Exception {
        store(-7L, HexFormat.of().parseHex("4e414e4f4653450125ffeb118e42fa28"
                + "6465666768696a6b6c6d6e6f707172737475767778797a7b7c7d7e7f80818283"
                + "c64ae130ff8699131a3e00d97a8e72a5f193da44a5d7755435463f61361e4fd404bf5d2249"));

        assertEquals("encrypted by the book", text(storage.readAsStream(-7L)));
        assertEquals(21L, storage.size(-7L));
    }

    /**
     * Every way to save gives the described format, and every way to read reads it, around the ends of the chunks.
     */
    @Test
    void filesOfAnySizeAreStoredAsDescribed() throws Exception {
        for (int size : new int[]{0, 1, CHUNK - 1, CHUNK, CHUNK + 1, 2 * CHUNK, 2 * CHUNK + 5}) {
            byte[] content = content(size);

            SaveResult saved = storage.save(1L, new ByteArrayInputStream(content));
            SaveResult written = storage.write(2L, out -> out.write(content));
            try (StagedSave staged = storage.stage(3L, new ByteArrayInputStream(content))) {
                assertEquals(size, staged.getResult().getBytesSaved());
                assertEquals(saved.getSha256(), staged.getResult().getSha256());
                staged.commit();
            }

            assertEquals(size, saved.getBytesSaved());
            assertEquals(size, written.getBytesSaved());
            assertEquals(Sha256.hex(content), saved.getSha256());
            assertEquals(saved.getSha256(), written.getSha256());
            for (long id = 1; id <= 3; id++) {
                int chunks = Math.max(1, (size + CHUNK - 1) / CHUNK);
                assertEquals(HEADER + size + 16 * chunks, stored(id).length, "size " + size);
                assertArrayEquals(content, ByTheBook.decrypt(stored(id), KEY, id));
                assertEquals(size, storage.size(id));
                assertArrayEquals(content, storage.readAsStream(id).readAllBytes());
                ByteArrayOutputStream out = new ByteArrayOutputStream();
                storage.read(id, out);
                assertArrayEquals(content, out.toByteArray());
            }
        }
    }

    @Test
    void theEndOfAFileIsDecryptedAlone() throws Exception {
        for (int size : new int[]{0, 1, CHUNK - 1, CHUNK, CHUNK + 1, 2 * CHUNK, 3 * CHUNK + 5}) {
            byte[] content = content(size);
            storage.save(1L, new ByteArrayInputStream(content));

            for (int maxBytes : new int[]{0, 1, 5, 6, CHUNK, CHUNK + 6, 2 * CHUNK, Integer.MAX_VALUE}) {
                FileTail tail = storage.readTail(1L, maxBytes);

                assertEquals(size, tail.fileSize());
                assertArrayEquals(Arrays.copyOfRange(content, Math.max(0, size - maxBytes), size), tail.bytes(),
                        maxBytes + " of " + size);
            }
        }
    }

    @Test
    void theTailIsReadFromTheEndOfTheStoredFile() throws Exception {
        List<Integer> asked = new ArrayList<>();
        MemoryStorage original = new MemoryStorage() {
            @Override
            public FileTail readTail(Long id, int maxBytes) throws StorageException {
                asked.add(maxBytes);
                return super.readTail(id, maxBytes);
            }
        };
        EncryptedProxyStorage storage = encrypted(original);
        storage.save(1L, new ByteArrayInputStream(content(10 * CHUNK)));

        storage.readTail(1L, 50);

        assertEquals(List.of(HEADER + 2 * STORED_CHUNK), asked, "two chunks at most hold 50 bytes, one reading");
    }

    /**
     * A salt of its own for every version: equal files don't look equal.
     */
    @Test
    void theSameContentIsStoredDifferentlyEachTime() throws Exception {
        storage.save(1L, bytes("the same content"));
        byte[] first = stored(1L);
        storage.save(1L, bytes("the same content"));
        byte[] second = stored(1L);

        assertArrayEquals(Arrays.copyOf(first, 16), Arrays.copyOf(second, 16), "the format and the key");
        assertFalse(Arrays.equals(first, 16, 48, second, 16, 48), "the salt");
        assertFalse(Arrays.equals(first, 48, first.length, second, 48, second.length), "the content");
        assertFalse(new String(first, StandardCharsets.ISO_8859_1).contains("same"));
    }

    /**
     * A writer run twice, say by an original storage that tries a write again, must not encrypt two contents with the
     * key and the nonces of one.
     */
    @Test
    void aRepeatedWriteGetsASaltOfItsOwn() throws Exception {
        List<byte[]> attempts = new ArrayList<>();
        MemoryStorage original = new MemoryStorage() {
            @Override
            public SaveResult write(Long id, ContentWriter writer) throws StorageException {
                for (int attempt = 0; attempt < 2; attempt++) {
                    ByteArrayOutputStream out = new ByteArrayOutputStream();
                    try {
                        writer.writeTo(out);
                    } catch (IOException e) {
                        throw new StorageException("Can't write", e, id);
                    }
                    attempts.add(out.toByteArray());
                }
                return super.save(id, new ByteArrayInputStream(attempts.get(1)));
            }
        };
        EncryptedProxyStorage storage = encrypted(original);

        assertEquals(3L, storage.write(1L, out -> out.write(new byte[]{'1', '2', '3'})).getBytesSaved());

        assertFalse(Arrays.equals(attempts.get(0), 16, 48, attempts.get(1), 16, 48));
        assertEquals("123", text(storage.readAsStream(1L)));
    }

    private void assertDamaged(long id, String cause) {
        StorageFileDamagedException e = assertThrows(StorageFileDamagedException.class,
                () -> storage.read(id, OutputStream.nullOutputStream()));
        assertEquals("The file for id '" + id + "' is damaged", e.getMessage());
        assertEquals(id, e.getFileId());
        assertEquals(cause, e.getCause().getMessage());
    }

    private static String chunk(int number, long id) {
        return "Chunk " + number + " of the file for id '" + id + "' is not the one that was saved: the file was "
                + "changed, cut off or stored under another id";
    }

    @Test
    void anyChangedByteIsFound() throws Exception {
        storage.save(1L, new ByteArrayInputStream(content(CHUNK + 10)));
        byte[] good = stored(1L);

        for (int position : new int[]{16, 47, 48, HEADER + CHUNK, HEADER + STORED_CHUNK - 1}) {
            byte[] bad = good.clone();
            bad[position] ^= 1;
            store(1L, bad);

            assertDamaged(1L, chunk(0, 1));
            StorageException e = assertThrows(StorageFileDamagedException.class, () -> storage.readAsStream(1L),
                    "the first chunk is checked before the stream is given");
            assertEquals(chunk(0, 1), e.getCause().getMessage());
        }
        for (int position : new int[]{HEADER + STORED_CHUNK, good.length - 1}) {
            byte[] bad = good.clone();
            bad[position] ^= 1;
            store(1L, bad);

            assertDamaged(1L, chunk(1, 1));
        }
    }

    /**
     * What was read before the damage is right; the reader learns of the damage instead of the end of the file, and
     * however often it tries.
     */
    @Test
    void aReaderGetsAnExceptionInPlaceOfTheDamagedChunk() throws Exception {
        byte[] content = content(3 * CHUNK);
        storage.save(1L, new ByteArrayInputStream(content));
        store(1L, Arrays.copyOf(stored(1L), HEADER + 2 * STORED_CHUNK));

        try (InputStream in = storage.readAsStream(1L)) {
            assertArrayEquals(Arrays.copyOf(content, CHUNK), in.readNBytes(CHUNK));
            for (int attempt = 0; attempt < 3; attempt++) {
                assertEquals(chunk(1, 1), assertThrows(IOException.class, in::read).getMessage());
            }
        }
    }

    @Test
    void aFileCutOffAnywhereIsFound() throws Exception {
        storage.save(1L, new ByteArrayInputStream(content(2 * CHUNK)));
        byte[] good = stored(1L);

        store(1L, Arrays.copyOf(good, good.length - 1));
        assertDamaged(1L, chunk(1, 1));
        store(1L, Arrays.copyOf(good, HEADER + STORED_CHUNK + 15)); // less than a tag
        assertDamaged(1L, chunk(1, 1));
        store(1L, Arrays.copyOf(good, HEADER + STORED_CHUNK)); // a whole number of chunks
        assertDamaged(1L, chunk(0, 1));
        store(1L, Arrays.copyOf(good, HEADER));
        assertDamaged(1L, chunk(0, 1));
        for (int length : new int[]{HEADER - 1, 8}) {
            store(1L, Arrays.copyOf(good, length));
            assertDamaged(1L, "The file is shorter than its header");
        }
    }

    @Test
    void addedAndReorderedChunksAreFound() throws Exception {
        storage.save(1L, new ByteArrayInputStream(content(3 * CHUNK)));
        byte[] good = stored(1L);

        store(1L, Arrays.copyOf(good, good.length + 1));
        assertDamaged(1L, chunk(2, 1));

        byte[] swapped = good.clone();
        System.arraycopy(good, HEADER, swapped, HEADER + STORED_CHUNK, STORED_CHUNK);
        System.arraycopy(good, HEADER + STORED_CHUNK, swapped, HEADER, STORED_CHUNK);
        store(1L, swapped);
        assertDamaged(1L, chunk(0, 1));
    }

    /**
     * Renaming a file on the disk doesn't pass it off as another one.
     */
    @Test
    void aFileOfAnotherIdIsFound() throws Exception {
        storage.save(1L, bytes("a salary of 100"));
        store(2L, stored(1L));

        assertDamaged(2L, chunk(0, 2));
        assertThrows(StorageFileDamagedException.class, () -> storage.readTail(2L, 4));
    }

    private void assertUnreadable(String message) {
        StorageException e = assertThrows(StorageException.class, () -> storage.readAsStream(1L));
        assertEquals(StorageException.class, e.getClass(), "not known to be damaged");
        assertEquals(message, e.getMessage());
        assertEquals(1L, e.getFileId());
        assertEquals(message, assertThrows(StorageException.class, () -> storage.readTail(1L, 4)).getMessage());
        assertEquals(message, assertThrows(StorageException.class,
                () -> storage.read(1L, OutputStream.nullOutputStream())).getMessage());
    }

    @Test
    void whatThisStorageCantReadIsNamed() throws Exception {
        for (String content : new String[]{"", "NANO", "NANOFSE", "a file saved before the storage was encrypted"}) {
            store(1L, content.getBytes(StandardCharsets.UTF_8));
            assertUnreadable("The file for id '1' is not encrypted");
        }

        storage.save(1L, bytes("123"));
        byte[] newer = stored(1L);
        newer[7] = 2;
        store(1L, newer);
        assertUnreadable("The file for id '1' is encrypted in format 2, which this version of the library can't read");

        byte[] otherKey = stored(1L);
        otherKey[7] = 1;
        otherKey[8] = (byte) 0xff;
        store(1L, otherKey);
        assertUnreadable("The file for id '1' is encrypted with the key ffffeb118e42fa28, which is not set");
    }

    /**
     * A disk that fails says nothing about the file.
     */
    @Test
    void aFailureToReadIsNoDamage() throws Exception {
        List<String> closed = new ArrayList<>();
        int[] failAt = new int[1];
        MemoryStorage original = new MemoryStorage() {
            @Override
            public InputStream readAsStream(Long id) throws StorageException {
                return new FilterInputStream(super.readAsStream(id)) {
                    private int position;

                    @Override
                    public int read(byte[] b, int off, int len) throws IOException {
                        if (position >= failAt[0]) {
                            throw new IOException("bad sector");
                        }
                        int n = super.read(b, off, Math.min(len, failAt[0] - position));
                        position += n;
                        return n;
                    }

                    @Override
                    public void close() throws IOException {
                        closed.add("close");
                        throw new IOException("can't close either");
                    }
                };
            }
        };
        EncryptedProxyStorage storage = encrypted(original);
        storage.save(1L, new ByteArrayInputStream(content(4 * CHUNK)));

        for (int position : new int[]{10, 100}) {
            failAt[0] = position;
            closed.clear();
            StorageException e = assertThrows(StorageException.class, () -> storage.readAsStream(1L));

            assertEquals(StorageException.class, e.getClass());
            assertEquals("Can't read file for id '1'", e.getMessage());
            assertEquals(1L, e.getFileId());
            assertEquals("bad sector", e.getCause().getMessage());
            assertEquals("can't close either", e.getCause().getSuppressed()[0].getMessage());
            assertEquals(List.of("close"), closed);
        }

        failAt[0] = HEADER + STORED_CHUNK + 10;
        StorageException e = assertThrows(StorageException.class,
                () -> storage.read(1L, OutputStream.nullOutputStream()));
        assertEquals(StorageException.class, e.getClass());
        assertEquals("Can't read file for id '1'", e.getMessage());
        assertEquals("bad sector", e.getCause().getMessage());

        failAt[0] = 10;
        e = assertThrows(StorageException.class, () -> storage.readTail(1L, 4));
        assertEquals("Can't read file for id '1'", e.getMessage());
        assertEquals("bad sector", e.getCause().getMessage());
    }

    @Test
    void aStoredFileIsClosedIfItCantBeDecrypted() throws Exception {
        List<String> closed = new ArrayList<>();
        MemoryStorage original = new MemoryStorage() {
            @Override
            public InputStream readAsStream(Long id) throws StorageException {
                return new FilterInputStream(super.readAsStream(id)) {
                    @Override
                    public void close() {
                        closed.add("close");
                    }
                };
            }
        };
        EncryptedProxyStorage storage = encrypted(original);
        storage.save(1L, bytes("123"));
        original.save(2L, bytes("not encrypted"));
        original.save(3L, original.readAsStream(1L));
        closed.clear();

        assertThrows(StorageException.class, () -> storage.readAsStream(2L));
        assertEquals(1, closed.size());
        assertThrows(StorageException.class, () -> storage.readAsStream(3L));
        assertEquals(2, closed.size());

        InputStream in = storage.readAsStream(1L);
        assertEquals(2, closed.size());
        in.close();
        assertEquals(3, closed.size());
        assertEquals("Stream closed", assertThrows(IOException.class, in::read).getMessage());
        assertEquals("Stream closed", assertThrows(IOException.class, in::available).getMessage());
    }

    @Test
    void theStreamKeepsTheContractOfInputStream() throws Exception {
        storage.save(1L, new ByteArrayInputStream(new byte[]{(byte) 0xff, 2, 3, 4}));

        try (InputStream in = storage.readAsStream(1L)) {
            assertEquals(4, in.available());
            assertEquals(255, in.read());
            byte[] buffer = new byte[10];
            assertEquals(0, in.read(buffer, 0, 0));
            assertEquals(2, in.read(buffer, 5, 2));
            assertArrayEquals(new byte[]{0, 0, 0, 0, 0, 2, 3, 0, 0, 0}, buffer);
            assertEquals(1, in.available());
            assertEquals(1, in.read(buffer, 0, 10));
            assertEquals(0, in.available());
            assertEquals(-1, in.read(buffer, 0, 10));
            assertEquals(-1, in.read());
            assertThrows(IndexOutOfBoundsException.class, () -> in.read(buffer, 5, 6));
        }
    }

    /**
     * A socket gives a few bytes at a time; a chunk is whole anyway.
     */
    @Test
    void aSourceMayGiveItsBytesInAnyPortions() throws Exception {
        byte[] content = content(2 * CHUNK + 100);
        InputStream slow = new FilterInputStream(new ByteArrayInputStream(content)) {
            private int portion;

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                portion = (portion + 1) % 300; // sometimes none, which is not the end
                return super.read(b, off, Math.min(len, portion));
            }
        };

        assertEquals(content.length, storage.save(1L, slow).getBytesSaved());

        assertArrayEquals(content, ByTheBook.decrypt(stored(1L), KEY, 1L));
    }

    /**
     * The original storage writes what a read gives it: the header, a chunk and its tag one by one would be three
     * writes to the disk instead of one.
     */
    @Test
    void aReadFillsTheBuffer() throws Exception {
        List<Integer> reads = new ArrayList<>();
        MemoryStorage original = new MemoryStorage() {
            @Override
            public SaveResult save(Long id, InputStream in) throws StorageException {
                try (in) {
                    for (int n; (n = in.read(new byte[CHUNK])) >= 0; ) {
                        reads.add(n);
                    }
                    return new SaveResult(0, "");
                } catch (IOException e) {
                    throw new StorageException("Can't read", e, id);
                }
            }
        };

        encrypted(original).save(1L, new ByteArrayInputStream(content(2 * CHUNK)));

        assertEquals(List.of(CHUNK, CHUNK, HEADER + 2 * 16), reads);
    }

    @Test
    void aWriterMayWriteInAnyPortions() throws Exception {
        byte[] content = content(2 * CHUNK + 100);

        storage.write(1L, out -> {
            out.write(content[0]);
            out.write(content, 1, 10);
            out.flush();
            out.write(content, 11, CHUNK);
            out.write(content, 11 + CHUNK, content.length - 11 - CHUNK);
        });

        assertArrayEquals(content, ByTheBook.decrypt(stored(1L), KEY, 1L));
    }

    @Test
    void flushingAWriterReachesTheOriginalStorage() throws Exception {
        List<String> flushed = new ArrayList<>();
        MemoryStorage original = new MemoryStorage() {
            @Override
            public SaveResult write(Long id, ContentWriter writer) throws StorageException {
                return super.write(id, out -> writer.writeTo(new java.io.FilterOutputStream(out) {
                    @Override
                    public void flush() throws IOException {
                        flushed.add("flush");
                        super.flush();
                    }
                }));
            }
        };

        encrypted(original).write(1L, OutputStream::flush);

        assertEquals(List.of("flush"), flushed);
    }

    /**
     * The sizes no encrypted file has.
     */
    @Test
    void anImpossibleSizeIsDamage() throws Exception {
        for (int length : new int[]{1, HEADER, HEADER + 15, HEADER + STORED_CHUNK + 1, HEADER + STORED_CHUNK + 16}) {
            store(1L, new byte[length]);
            StorageException e = assertThrows(StorageFileDamagedException.class, () -> storage.size(1L));
            assertEquals(1L, e.getFileId());
            assertEquals("No encrypted file is " + length + " bytes long", e.getCause().getMessage());
        }
        store(1L, new byte[HEADER + 16]);
        assertEquals(0L, storage.size(1L));
        store(1L, new byte[HEADER + STORED_CHUNK + 17]);
        assertEquals(CHUNK + 1L, storage.size(1L));
    }

    @Test
    void aDamagedEndIsFoundByItself() throws Exception {
        storage.save(1L, new ByteArrayInputStream(content(3 * CHUNK)));
        byte[] good = stored(1L);

        byte[] bad = good.clone();
        bad[good.length - 1] ^= 1;
        store(1L, bad);
        StorageException e = assertThrows(StorageFileDamagedException.class, () -> storage.readTail(1L, 0),
                "the last chunk proves the size, even if nothing of it is asked for");
        assertEquals(chunk(2, 1), e.getCause().getMessage());

        store(1L, Arrays.copyOf(good, HEADER + STORED_CHUNK + 16));
        e = assertThrows(StorageFileDamagedException.class, () -> storage.readTail(1L, 4));
        assertEquals("No encrypted file is " + (HEADER + STORED_CHUNK + 16) + " bytes long",
                e.getCause().getMessage());
    }

    /**
     * The end and the header of a large file are read one after the other: a save between them is no damage.
     */
    @Test
    void aFileReplacedWhileItsEndIsReadIsReadAgain() throws Exception {
        for (int newSize : new int[]{3 * CHUNK, 4 * CHUNK + 7, 10}) {
            byte[] replacement = content(newSize);
            int[] tails = new int[1];
            EncryptedProxyStorage[] opened = new EncryptedProxyStorage[1];
            MemoryStorage original = new MemoryStorage() {
                @Override
                public FileTail readTail(Long id, int maxBytes) throws StorageException {
                    FileTail tail = super.readTail(id, maxBytes);
                    if (tails[0]++ == 0) {
                        opened[0].save(id, new ByteArrayInputStream(replacement));
                    }
                    return tail;
                }
            };
            opened[0] = encrypted(original);
            opened[0].save(1L, new ByteArrayInputStream(new byte[3 * CHUNK]));

            FileTail tail = opened[0].readTail(1L, 9);

            assertEquals(newSize, tail.fileSize());
            assertArrayEquals(Arrays.copyOfRange(replacement, newSize - 9, newSize), tail.bytes());
            assertEquals(2, tails[0]);
        }
    }

    @Test
    void aFileDeletedWhileItsEndIsReadIsMissing() throws Exception {
        MemoryStorage original = new MemoryStorage() {
            @Override
            public FileTail readTail(Long id, int maxBytes) throws StorageException {
                FileTail tail = super.readTail(id, maxBytes);
                delete(id);
                return tail;
            }
        };
        EncryptedProxyStorage storage = encrypted(original);
        storage.save(1L, new ByteArrayInputStream(content(3 * CHUNK)));

        assertThrows(StorageFileNotFoundException.class, () -> storage.readTail(1L, 4));
    }

    @Test
    void theStatisticsAreThoseOfTheOriginalStorage() throws Exception {
        List<String> rebuilt = new ArrayList<>();
        MemoryStorage original = new MemoryStorage() {
            @Override
            public void rebuild() {
                rebuilt.add("rebuild");
            }
        };
        EncryptedProxyStorage storage = encrypted(original);
        storage.save(1L, bytes("123"));

        storage.rebuild();

        assertEquals(List.of("rebuild"), rebuilt);
        assertEquals(HEADER + 3L + 16, storage.getStorageInfo().getTotalSize());
        assertSame(original, storage.getOriginalStorage());
    }

    @Test
    void aFailureOfTheOriginalStorageIsThrownAsItIs() throws Exception {
        StorageException failure = new StorageException("disk full", 1L);
        TestStreams.BrokenInputStream in = new TestStreams.BrokenInputStream(10);
        MemoryStorage original = new MemoryStorage() {
            @Override
            public SaveResult save(Long id, InputStream in) throws StorageException {
                try {
                    in.close();
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
                throw failure;
            }
        };

        assertSame(failure, assertThrows(StorageException.class, () -> encrypted(original).save(1L, in)));
        assertTrue(in.isClosed());
        assertNull(failure.getCause());
    }
}
