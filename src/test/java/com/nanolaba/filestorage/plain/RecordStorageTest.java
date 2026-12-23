package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.FileTail;
import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;
import com.nanolaba.filestorage.TestStreams;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The contract and the format of a {@link RecordStorage}; its settings and what it forces to the disk have tests of
 * their own.
 */
public class RecordStorageTest extends AbstractStorageTest<RecordStorage> {

    private static final String LONGEST = "123456789012345678901234567";

    @Override
    protected RecordStorage createStorage(Path dir) throws Exception {
        return opened(dir);
    }

    @Override
    protected long maxFileSize() {
        return LONGEST.length();
    }

    @Override
    protected boolean tracksStatistics() {
        return false;
    }

    static RecordStorage opened(Path root) throws Exception {
        RecordStorage storage = new RecordStorage();
        storage.setRootDirectory(root.toString());
        storage.init();
        return storage;
    }

    private static Set<Long> ids(IStorage storage) throws StorageException {
        Set<Long> ids = new HashSet<>();
        storage.forEachId(ids::add);
        return ids;
    }

    private List<String> files() throws IOException {
        try (Stream<Path> files = Files.list(tempDir)) {
            return files.map(file -> file.getFileName().toString()).sorted().toList();
        }
    }

    /**
     * Changes a byte of the stored file.
     */
    private void damage(String file, long position) throws IOException {
        try (RandomAccessFile bytes = new RandomAccessFile(tempDir.resolve(file).toFile(), "rw")) {
            bytes.seek(position);
            int b = bytes.read();
            bytes.seek(position);
            bytes.write(b ^ 0x40);
        }
    }

    @Test
    void theRecordOfAnIdIsAtItsPlace() throws Exception {
        storage.save(65536L * 15 + 2, bytes("123"));
        storage.save(-1L, bytes("4"));

        assertEquals(List.of("-1.rec", "15.rec", "storage.properties"), files());
        byte[] file = Files.readAllBytes(tempDir.resolve("15.rec"));
        assertEquals(96, file.length);
        assertArrayEquals(new byte[64], Arrays.copyOf(file, 64), "no files with the ids before");
        assertArrayEquals(new RecordFormat(32, 65536).encode(new byte[]{'1', '2', '3'}),
                Arrays.copyOfRange(file, 64, 96));
        assertEquals(65536L * 32, Files.size(tempDir.resolve("-1.rec")));
    }

    @Test
    void neighboursDoNotTouchEachOther() throws Exception {
        for (long id = -3; id <= 3; id++) {
            storage.save(id, bytes(LONGEST));
        }
        storage.save(0L, bytes("new"));
        storage.delete(1L);

        assertEquals(Set.of(-3L, -2L, -1L, 0L, 2L, 3L), ids(storage));
        assertEquals("new", text(storage.readAsStream(0L)));
        for (long id : new long[]{-3, -2, -1, 2, 3}) {
            assertEquals(LONGEST, text(storage.readAsStream(id)));
        }
        assertEquals(List.of("-1.rec", "0.rec", "storage.properties"), files());
    }

    @Test
    void anEmptyFileExists() throws Exception {
        storage.save(1L, bytes(""));

        assertTrue(storage.isExists(1L));
        assertEquals(0L, storage.size(1L));
        assertEquals("", text(storage.readAsStream(1L)));
        assertEquals(Set.of(1L), ids(storage));
    }

    @Test
    void contentThatDoesNotFitIsRefused() throws Exception {
        storage.save(1L, bytes(LONGEST));
        String longer = LONGEST + "8";

        for (Executable save : List.<Executable>of(
                () -> storage.save(1L, bytes(longer)),
                () -> storage.stage(1L, bytes(longer)),
                () -> storage.write(1L, out -> out.write(longer.getBytes())),
                () -> storage.write(1L, out -> out.write(new byte[1_000_000])))) {
            StorageException e = assertThrows(StorageException.class, save);
            assertEquals("The content for id '1' doesn't fit into a record: it is longer than 27 bytes",
                    e.getMessage());
            assertEquals(1L, e.getFileId());
            assertEquals(LONGEST, text(storage.readAsStream(1L)));
        }
    }

    @Test
    void deletingAMissingFileWritesNothing() throws Exception {
        storage.delete(5L);

        assertEquals(List.of("storage.properties"), files());
    }

    /**
     * A record of nothing but damage is a file that can't be read, not a missing one.
     */
    @Test
    void aDamagedRecordIsAnErrorUntilItIsSavedAgain() throws Exception {
        List<String> pauses = new ArrayList<>();
        RecordStorage storage = new RecordStorage() {
            @Override
            void pause() {
                pauses.add("pause");
            }
        };
        storage.setRootDirectory(tempDir.toString());
        storage.init();
        storage.save(1L, bytes("123"));
        storage.save(2L, bytes("4"));
        damage("0.rec", 34);

        for (Executable read : List.<Executable>of(
                () -> storage.readAsStream(1L),
                () -> storage.read(1L, new ByteArrayOutputStream()),
                () -> storage.readTail(1L, 1),
                () -> storage.size(1L))) {
            pauses.clear();
            StorageFileDamagedException e = assertThrows(StorageFileDamagedException.class, read);
            assertEquals("The file for id '1' is damaged", e.getMessage());
            assertEquals(1L, e.getFileId());
            assertEquals(9, pauses.size(), "read ten times, as another process may be writing it");
        }
        assertTrue(storage.isExists(1L));
        assertEquals(Set.of(1L, 2L), ids(storage));
        assertEquals("4", text(storage.readAsStream(2L)));

        storage.save(1L, bytes("56"));
        assertEquals("56", text(storage.readAsStream(1L)));

        damage("0.rec", 34);
        storage.delete(1L);
        assertFalse(storage.isExists(1L));
    }

    /**
     * What a reader can see while another process writes the record: a part of the new one.
     */
    @Test
    void aRecordBeingWrittenIsReadAgain() throws Exception {
        RecordStorage writer = storage;
        RecordStorage reader = new RecordStorage() {
            private int pauses;

            @Override
            void pause() {
                if (++pauses == 9) {
                    try {
                        writer.save(1L, bytes("whole"));
                    } catch (StorageException e) {
                        throw new AssertionError(e);
                    }
                }
            }
        };
        reader.setRootDirectory(tempDir.toString());
        reader.init();
        writer.save(1L, bytes("torn"));
        damage("0.rec", 33);

        assertEquals("whole", text(reader.readAsStream(1L)));
    }

    @Test
    void thePauseLastsAboutAMillisecond() {
        long longest = 0;
        for (int i = 0; i < 20; i++) {
            long start = System.nanoTime();
            storage.pause();
            longest = Math.max(longest, System.nanoTime() - start);
        }
        assertTrue(longest >= 500_000, "the longest pause took " + longest + " ns");
    }

    @Test
    void aRecordCutOffAtTheEndOfTheFileIsDamaged() throws Exception {
        storage.save(1L, bytes("123"));
        try (RandomAccessFile file = new RandomAccessFile(tempDir.resolve("0.rec").toFile(), "rw")) {
            file.setLength(40);
        }

        assertThrows(StorageFileDamagedException.class, () -> storage.readAsStream(1L));
        assertEquals(Set.of(1L), ids(storage));
        assertEquals(1L, storage.getStorageInfo().getFileCount());

        storage.save(1L, bytes("4"));
        assertEquals("4", text(storage.readAsStream(1L)));
    }

    @Test
    void theEndOfTheContentNotOfTheRecord() throws Exception {
        storage.save(1L, bytes("12345"));

        FileTail tail = storage.readTail(1L, 2);

        assertEquals(5L, tail.fileSize());
        assertArrayEquals(new byte[]{'4', '5'}, tail.bytes());
    }

    @Test
    void filesOfOthersAreNotListed() throws Exception {
        storage.save(1L, bytes("1"));
        byte[] records = Files.readAllBytes(tempDir.resolve("0.rec"));
        for (String name : new String[]{"00.rec", "-0.rec", "+1.rec", "x.rec", ".rec", "1.rec.bak", "1rec",
                "9223372036854775807.rec", "99999999999999999999.rec"}) {
            Files.write(tempDir.resolve(name), records);
        }
        Files.createDirectory(tempDir.resolve("nested"));

        assertEquals(Set.of(1L), ids(storage));
        assertEquals(1L, storage.getStorageInfo().getFileCount());
    }

    @Test
    void recordsPastTheEndOfAFileHaveNoId() throws Exception {
        RecordStorage small = new RecordStorage();
        small.setRootDirectory(tempDir.resolve("small").toString());
        small.setRecordsPerFile(2);
        small.init();
        small.save(1L, bytes("1"));
        byte[] records = Files.readAllBytes(tempDir.resolve("small/0.rec"));
        byte[] longer = Arrays.copyOf(records, 128);
        System.arraycopy(records, 32, longer, 96, 32);
        Files.write(tempDir.resolve("small/0.rec"), longer);

        assertEquals(Set.of(1L), ids(small));
    }

    /**
     * A number of records that is not a power of two leaves files at the ends of the range of ids incomplete.
     */
    @Test
    void anyNumberOfRecordsInAFileKeepsEveryId() throws Exception {
        RecordStorage storage = new RecordStorage();
        storage.setRootDirectory(tempDir.resolve("odd").toString());
        storage.setRecordsPerFile(1000);
        storage.init();
        Set<Long> expected = Set.of(Long.MIN_VALUE, Long.MIN_VALUE + 1, -1001L, -1000L, -1L, 0L, 999L, 1000L,
                Long.MAX_VALUE);

        for (Long id : expected) {
            storage.save(id, bytes("" + id));
        }

        assertEquals(expected, ids(storage));
        for (Long id : expected) {
            assertEquals("" + id, text(storage.readAsStream(id)));
        }
    }

    @Test
    void anotherInstanceSeesEveryChange() throws Exception {
        RecordStorage other = opened(tempDir);
        storage.save(1L, bytes("1"));
        assertEquals("1", text(other.readAsStream(1L)));

        other.save(1L, bytes("22"));
        assertEquals("22", text(storage.readAsStream(1L)));

        storage.delete(1L);
        assertFalse(other.isExists(1L));
    }

    @Test
    void aReaderNeverSeesAMixOfTwoVersions() throws Exception {
        RecordStorage writer = opened(tempDir);
        writer.setSyncOnSave(false);
        String a = "a".repeat(27);
        String b = "b".repeat(20);
        writer.save(1L, bytes(a));

        inParallel(4000, i -> {
            if (i % 2 == 0) {
                writer.save(1L, bytes(i % 4 == 0 ? a : b));
            } else {
                String read = text(storage.readAsStream(1L));
                assertTrue(read.equals(a) || read.equals(b), read);
            }
        });
    }

    @Test
    void theInfoCountsTheRecords() throws Exception {
        LocalDate before = LocalDate.now();
        assertEquals(0L, storage.getStorageInfo().getFileCount());
        assertEquals(0L, storage.getStorageInfo().getTotalSize());

        storage.save(1L, bytes("12345"));
        storage.save(1L, bytes("12"));
        storage.save(-70_000L, bytes("123"));
        storage.save(3L, bytes("1"));
        storage.save(4L, bytes("damaged"));
        storage.delete(3L);
        damage("0.rec", 4 * 32 + 1);

        IStorageInfo info = storage.getStorageInfo();
        assertEquals(3L, info.getFileCount());
        assertEquals(5L, info.getTotalSize(), "a damaged record has no size");
        assertNull(info.getLastRebuild());
        assertEquals(ZoneId.systemDefault(), info.getZone());
        assertEquals(Files.getLastModifiedTime(tempDir.resolve("storage.properties")).toInstant(), info.getCreated());
        var days = info.getDays(LocalDate.MIN, LocalDate.MAX);
        assertEquals(before, days.get(0).date());
        var today = days.get(days.size() - 1);
        assertTrue(ChronoUnit.DAYS.between(before, today.date()) <= 1);
        assertEquals(3L, today.files());
        assertEquals(5L, today.bytes());
        assertFalse(today.exact(), "no history is kept");
        assertEquals(List.of(), info.getDays(before.plusDays(2), LocalDate.MAX));
    }

    @Test
    void theInfoOfALostRootFails() throws Exception {
        Files.delete(tempDir.resolve("storage.properties"));

        StorageException e = assertThrows(StorageException.class, () -> storage.getStorageInfo().getCreated());

        assertEquals("Can't read when the storage in " + tempDir + " was created", e.getMessage());
    }

    @Test
    void aListingOfALostRootFails() throws Exception {
        Files.delete(tempDir.resolve("storage.properties"));
        Files.delete(tempDir);

        StorageException e = assertThrows(StorageException.class, () -> storage.forEachId(id -> { }));

        assertEquals("Can't list the files in " + tempDir, e.getMessage());
        assertInstanceOf(IOException.class, e.getCause());
        Files.createDirectory(tempDir);
    }

    @Test
    void theRebuildChangesNothing() throws Exception {
        storage.save(1L, bytes("123"));

        storage.rebuild();

        assertEquals("123", text(storage.readAsStream(1L)));
        assertEquals(List.of("0.rec", "storage.properties"), files());
    }

    @Test
    void aFileThatCanNotBeOpenedFailsWithItsId() throws Exception {
        Files.createDirectory(tempDir.resolve("0.rec"));

        StorageException read = assertThrows(StorageException.class, () -> storage.readAsStream(1L));
        assertEquals("Can't read file for id '1'", read.getMessage());
        assertEquals(1L, read.getFileId());
        assertInstanceOf(IOException.class, read.getCause());

        StorageException save = assertThrows(StorageException.class, () -> storage.save(1L, bytes("1")));
        assertEquals("Can't save file for id '1'", save.getMessage());
        assertEquals(1L, save.getFileId());
        assertInstanceOf(IOException.class, save.getCause());
    }

    @Test
    void aFailingInputFailsTheSave() throws Exception {
        storage.save(1L, bytes("1"));
        TestStreams.BrokenInputStream in = new TestStreams.BrokenInputStream(3);

        StorageException e = assertThrows(StorageException.class, () -> storage.save(1L, in));

        assertEquals("Can't save file for id '1'", e.getMessage());
        assertInstanceOf(IOException.class, e.getCause());
        assertTrue(in.isClosed());
        assertEquals("1", text(storage.readAsStream(1L)));
    }

    @Test
    void aFailingWriterFailsTheWrite() {
        IOException failure = new IOException("no content");

        StorageException e = assertThrows(StorageException.class, () -> storage.write(1L, out -> {
            throw failure;
        }));

        assertEquals("Can't save file for id '1'", e.getMessage());
        assertSame(failure, e.getCause());
        assertThrows(NullPointerException.class, () -> storage.write(null, out -> {
            throw failure;
        }));
    }

    @Test
    void aFailingOutputFailsTheRead() throws Exception {
        storage.save(1L, bytes("123"));
        IOException failure = new IOException("the client went away");

        StorageException e = assertThrows(StorageException.class, () -> storage.read(1L, new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                throw failure;
            }
        }));

        assertEquals("Can't read file for id '1'", e.getMessage());
        assertSame(failure, e.getCause());
    }

    @Test
    void aSecondCommitSaysWhyItIsRefused() throws Exception {
        StagedSave committed = storage.stage(1L, bytes("1"));
        committed.commit();
        committed.discard();
        StagedSave discarded = storage.stage(2L, bytes("2"));
        discarded.discard();

        assertEquals("The file for id '1' is committed already",
                assertThrows(IllegalStateException.class, committed::commit).getMessage());
        assertEquals("The file for id '2' is discarded already",
                assertThrows(IllegalStateException.class, discarded::commit).getMessage());
        assertEquals(Set.of(1L), ids(storage));
    }

    /**
     * The failed save puts the previous record back, which must not undo a save that finished meanwhile.
     */
    @Test
    void aFailedSaveDoesNotUndoAnotherOne() throws Exception {
        List<CompletableFuture<Void>> second = new ArrayList<>();
        RecordStorage storage = new RecordStorage() {
            @Override
            void forceFile(RandomAccessFile file) throws IOException {
                if (second.isEmpty() && isOpen()) {
                    second.add(CompletableFuture.runAsync(() -> {
                        try {
                            save(1L, bytes("second"));
                        } catch (StorageException e) {
                            throw new AssertionError(e);
                        }
                    }));
                    try {
                        second.get(0).get(300, TimeUnit.MILLISECONDS);
                    } catch (Exception waiting) {
                        // It waits for this save.
                    }
                    throw new IOException("disk failure");
                }
            }

            private boolean isOpen() {
                return Files.exists(tempDir.resolve("0.rec"));
            }
        };
        storage.setRootDirectory(tempDir.toString());
        storage.init();

        assertThrows(StorageException.class, () -> storage.save(1L, bytes("first")));
        second.get(0).join();

        assertEquals("second", text(storage.readAsStream(1L)));
    }
}
