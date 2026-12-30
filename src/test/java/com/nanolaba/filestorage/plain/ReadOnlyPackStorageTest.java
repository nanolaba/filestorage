package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.FileTail;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.TestStreams.BrokenInputStream;
import com.nanolaba.filestorage.memory.MemoryStorage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.plain.PackRoots.contents;
import static com.nanolaba.filestorage.plain.PackRoots.damage;
import static com.nanolaba.filestorage.plain.PackRoots.names;
import static com.nanolaba.filestorage.plain.PackRoots.opened;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertThrowsExactly;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class ReadOnlyPackStorageTest {

    @TempDir
    Path root;

    private final ReadOnlyPackStorage reader = new ReadOnlyPackStorage();

    @BeforeEach
    void setRoot() {
        reader.setRootDirectory(root.toString());
    }

    @Test
    void aMissingRootIsRefusedAndNotCreated() {
        ReadOnlyPackStorage storage = new ReadOnlyPackStorage();
        assertNull(storage.getRootDirectory());
        assertNull(storage.getLargeStorage());
        assertThrows(StorageException.class, storage::init);
        assertEquals("The storage is read-only",
                assertThrows(UnsupportedOperationException.class, storage::rebuild).getMessage());

        Path missing = root.resolve("missing");
        storage.setRootDirectoryFile(missing.toFile());
        assertEquals(missing.toAbsolutePath().toString(), storage.getRootDirectory());
        assertThrows(StorageException.class, storage::init);
        assertFalse(Files.exists(missing));
    }

    @Test
    void anEmptyRootIsLeftEmptyAndUnlocked() throws Exception {
        assertEquals(root.toString(), reader.getRootDirectory());
        assertThrows(IllegalStateException.class, reader::getStorageInfo);
        reader.init();
        assertEquals(Map.of(), contents(reader));
        assertTrue(names(root).isEmpty());

        try (PackStorage writer = opened(root)) {
            writer.save(1L, bytes("one"));
            assertEquals("one", text(reader.readAsStream(1L)));
        }
    }

    @Test
    void aDifferentOrUnreadableFormatIsRefused() throws Exception {
        Path format = root.resolve(StorageLayout.FILENAME);
        Files.writeString(format, "packFormat=2\n");
        assertThrows(StorageException.class, reader::init);
        Files.delete(format);
        Files.createDirectory(format);
        assertInstanceOf(IOException.class, assertThrows(StorageException.class, reader::init).getCause());
    }

    @Test
    void openingAndClosingWritesNoLockOrListAndLeavesTemporaryFilesAlone() throws Exception {
        try (PackStorage writer = opened(root)) {
            writer.save(1L, bytes("one"));
        }
        Files.delete(root.resolve("storage.lock"));
        Files.delete(root.resolve("000001.idx"));
        Files.writeString(root.resolve("pending.tmp"), "pending");
        var before = names(root);

        reader.init();
        assertEquals("one", text(reader.readAsStream(1L)));
        reader.close();

        assertEquals(before, names(root));
    }

    @Test
    void everyChangeIsRefusedAndTheInputsAreClosed() throws Exception {
        reader.init();
        BrokenInputStream save = new BrokenInputStream(0);
        BrokenInputStream stage = new BrokenInputStream(0);

        assertEquals("The storage in " + root + " is read-only",
                assertThrows(UnsupportedOperationException.class, () -> reader.save(1L, save)).getMessage());
        assertThrows(UnsupportedOperationException.class, () -> reader.stage(1L, stage));
        assertThrows(UnsupportedOperationException.class, () -> reader.write(1L, out -> fail()));
        assertThrows(UnsupportedOperationException.class, () -> reader.delete(1L));
        assertThrows(UnsupportedOperationException.class, reader::rebuild);
        assertTrue(save.isClosed());
        assertTrue(stage.isClosed());
        assertTrue(names(root).isEmpty());
    }

    @Test
    void aNullIdIsANullPointerException() throws Exception {
        reader.init();
        BrokenInputStream save = new BrokenInputStream(0);
        BrokenInputStream stage = new BrokenInputStream(0);

        assertThrows(NullPointerException.class, () -> reader.save(null, save));
        assertThrows(NullPointerException.class, () -> reader.stage(null, stage));
        assertTrue(save.isClosed());
        assertTrue(stage.isClosed());
        assertThrows(NullPointerException.class, () -> reader.write(null, out -> fail()));
        assertThrows(NullPointerException.class, () -> reader.delete(null));
        assertThrows(NullPointerException.class, () -> reader.read(null, OutputStream.nullOutputStream()));
        assertThrows(NullPointerException.class, () -> reader.readAsStream(null));
        assertThrows(NullPointerException.class, () -> reader.readTail(null, 1));
        assertThrows(NullPointerException.class, () -> reader.size(null));
        assertThrows(NullPointerException.class, () -> reader.isExists(null));
    }

    @Test
    void eachReadSeesTheLatestVersion() throws Exception {
        try (PackStorage writer = opened(root)) {
            writer.save(1L, bytes("one"));
            reader.init();
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            reader.read(1L, out);
            assertEquals("one", out.toString(StandardCharsets.UTF_8));

            writer.save(1L, bytes("another"));
            FileTail tail = reader.readTail(1L, 2);
            assertEquals(7L, tail.fileSize());
            assertArrayEquals(new byte[]{'e', 'r'}, tail.bytes());
            assertEquals(0, reader.readTail(1L, 0).bytes().length);
            assertThrows(IllegalArgumentException.class, () -> reader.readTail(1L, -1));
            writer.save(1L, bytes("four"));
            assertEquals(4L, reader.size(1L));
            writer.save(-1L, bytes(""));
            assertTrue(reader.isExists(-1L));
            writer.delete(1L);
            assertEquals(Map.of(-1L, ""), contents(reader));
            assertFalse(reader.isExists(1L));
            assertEquals(0L, reader.size(1L));
            assertEquals(1L, assertThrows(StorageFileNotFoundException.class, () -> reader.read(1L, out)).getFileId());
            assertThrows(StorageFileNotFoundException.class, () -> reader.readAsStream(1L));
            assertThrows(StorageFileNotFoundException.class, () -> reader.readTail(1L, 1));
            assertThrows(IllegalArgumentException.class, () -> reader.readTail(1L, -1));
        }
    }

    @Test
    void theStatisticsFollowTheWriter() throws Exception {
        try (PackStorage writer = opened(root)) {
            reader.init();
            IStorageInfo info = reader.getStorageInfo();
            writer.save(1L, bytes("one"));
            assertEquals(1L, info.getFileCount());
            writer.save(2L, bytes("two"));
            assertEquals(6L, info.getTotalSize());
            writer.delete(1L);
            DayInfo day = info.getDays(LocalDate.MIN, LocalDate.MAX).get(0);
            assertEquals(1L, day.files());
            assertEquals(3L, day.bytes());
            assertFalse(day.exact());
            assertEquals(writer.getStorageInfo().getCreated(), info.getCreated());
        }
    }

    @Test
    void bothStoragesAreReadAndCountedAndAPackedFileWins() throws Exception {
        MemoryStorage large = new MemoryStorage();
        try (PackStorage writer = PackRoots.storage(root)) {
            writer.setLargeStorage(large);
            writer.setMaxPackedSize(3);
            writer.init();
            writer.save(1L, bytes("one"));
            writer.save(2L, bytes("two"));
            assertThrows(StorageException.class, reader::init);
            reader.setLargeStorage(large);
            assertSame(large, reader.getLargeStorage());
            reader.init();

            writer.save(3L, bytes("large"));
            assertEquals("large", text(reader.readAsStream(3L)));
            assertArrayEquals(new byte[]{'e'}, reader.readTail(3L, 1).bytes());
            assertTrue(reader.isExists(3L));
            assertEquals(5L, reader.size(3L));
            assertEquals(3L, reader.getStorageInfo().getFileCount());
            assertEquals(11L, reader.getStorageInfo().getTotalSize());

            // An older version left behind if its deletion failed.
            large.save(1L, bytes("older"));
            assertEquals("one", text(reader.readAsStream(1L)));
            List<Long> ids = new ArrayList<>();
            reader.forEachId(ids::add);
            assertEquals(List.of(1L, 2L, 3L), ids.stream().sorted().toList());

            writer.save(1L, bytes("larger"));
            assertEquals("larger", text(reader.readAsStream(1L)));
            writer.delete(1L);
            assertFalse(reader.isExists(1L));
            assertEquals(0L, reader.size(1L));
            assertThrows(StorageFileNotFoundException.class, () -> reader.readAsStream(1L));
        }
    }

    /**
     * The writer replaces a large file with a packed one just after the reader looked in the segments.
     */
    @Test
    void aFileIsFoundWhileItMoves() throws Exception {
        try (PackStorage writer = PackRoots.storage(root)) {
            MemoryStorage large = new MemoryStorage() {
                @Override
                public InputStream readAsStream(Long id) throws StorageException {
                    writer.save(id, bytes("one"));
                    return super.readAsStream(id);
                }

                @Override
                public FileTail readTail(Long id, int maxBytes) throws StorageException {
                    writer.save(id, bytes("two"));
                    return super.readTail(id, maxBytes);
                }

                @Override
                public long size(Long id) throws StorageException {
                    writer.save(id, bytes("abc"));
                    return super.size(id);
                }

                @Override
                public boolean isExists(Long id) throws StorageException {
                    writer.save(id, bytes("x"));
                    return super.isExists(id);
                }
            };
            writer.setLargeStorage(large);
            writer.setMaxPackedSize(3);
            writer.init();
            for (long id = 1; id <= 4; id++) {
                writer.save(id, bytes("large"));
            }
            reader.setLargeStorage(large);
            reader.init();

            assertEquals("one", text(reader.readAsStream(1L)));
            assertArrayEquals(new byte[]{'o'}, reader.readTail(2L, 1).bytes());
            assertEquals(3L, reader.size(3L));
            assertTrue(reader.isExists(4L));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, PackEntry.HEADER_SIZE})
    void aFileWithADamagedHeaderOrContentIsStillInTheList(int position) throws Exception {
        Path segment = root.resolve("000001.pack");
        long offset;
        try (PackStorage writer = opened(root)) {
            writer.save(2L, bytes("intact"));
            offset = Files.size(segment);
            writer.save(1L, bytes("damaged"));
        }
        damage(segment, offset + position);
        reader.init();
        Files.delete(root.resolve("000001.idx")); // init already read the list.

        assertEquals(1L, assertThrows(StorageFileDamagedException.class, () -> reader.readAsStream(1L)).getFileId());
        assertThrows(StorageFileDamagedException.class, () -> reader.readTail(1L, 1));
        assertTrue(reader.isExists(1L));
        assertEquals(7L, reader.size(1L));
        List<Long> ids = new ArrayList<>();
        reader.forEachId(ids::add);
        assertEquals(List.of(1L, 2L), ids.stream().sorted().toList());
        assertEquals("intact", text(reader.readAsStream(2L)));
    }

    @Test
    void aSegmentThatIsAlwaysListedButNeverThereIsAReadFailure() throws Exception {
        var disk = new PackDisk() {
            int calls;

            @Override
            List<Path> list(Path root) {
                assertTrue(++calls <= 4, "the reader must give up");
                return calls == 1 ? List.of() : List.of(root.resolve("000001.pack"));
            }
        };
        reader.disk = disk;
        reader.init();

        StorageException failure = assertThrowsExactly(StorageException.class, () -> reader.size(1L));
        assertEquals(4, disk.calls, "once at init and three times while reading");
        assertEquals(1L, failure.getFileId());
        assertInstanceOf(NoSuchFileException.class, failure.getCause());
    }

    @Test
    void aFailureOfTheLargeStorageIsNotMistakenForAMissingFile() throws Exception {
        StorageException failure = new StorageException("no access", 1L);
        reader.setLargeStorage(new MemoryStorage() {
            boolean failed;

            @Override
            public InputStream readAsStream(Long id) throws StorageException {
                if (!failed) {
                    failed = true;
                    throw failure;
                }
                return super.readAsStream(id);
            }
        });
        reader.init();

        assertSame(failure, assertThrows(StorageException.class, () -> reader.readAsStream(1L)));
    }

    @Test
    void aReadFailureKeepsItsCauseAndId() throws Exception {
        try (PackStorage writer = opened(root)) {
            writer.save(1L, bytes("one"));
        }
        reader.init();
        OutputStream closed = OutputStream.nullOutputStream();
        closed.close();
        StorageException output = assertThrowsExactly(StorageException.class, () -> reader.read(1L, closed));
        assertEquals(1L, output.getFileId());
        assertInstanceOf(IOException.class, output.getCause());

        IOException failure = new IOException("no disk");
        reader.disk = new PackDisk() {
            @Override
            FileChannel open(Path file) throws IOException {
                throw failure;
            }
        };
        reader.init();
        StorageException input = assertThrowsExactly(StorageException.class, () -> reader.readAsStream(1L));
        assertEquals(1L, input.getFileId());
        assertSame(failure, input.getCause());
    }
}
