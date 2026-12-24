package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;
import com.nanolaba.filestorage.TestStreams;
import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.plain.PackRoots.contents;
import static com.nanolaba.filestorage.plain.PackRoots.damage;
import static com.nanolaba.filestorage.plain.PackRoots.killed;
import static com.nanolaba.filestorage.plain.PackRoots.names;
import static com.nanolaba.filestorage.plain.PackRoots.opened;
import static com.nanolaba.filestorage.plain.PackRoots.overwrite;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * What a {@link PackStorage} finds after its process was killed, the power was lost or the disk changed a byte.
 */
class PackStorageRecoveryTest {

    private static final String PACK = "000001.pack";
    private static final String LIST = "000001.idx";

    @TempDir
    Path tempDir;

    private Path root;

    @BeforeEach
    void root() {
        root = tempDir.resolve("pack");
    }

    private static List<String> warnings(MemoryLogger log) {
        return log.getEntries().stream().filter(entry -> entry.getLevel() == LogEntry.LogEntryLevel.WARN)
                .map(LogEntry::getFormattedMessage).toList();
    }

    @Test
    void nothingThatWasSavedIsLostWithTheProcess() throws Exception {
        try (PackStorage storage = opened(root)) {
            storage.save(1L, bytes("replaced"));
            storage.save(2L, bytes("deleted"));
            storage.save(1L, bytes("one"));
            storage.delete(2L);
            storage.stage(3L, bytes("staged"));
            storage.stage(4L, bytes("four")).commit();

            Path killed = killed(root);

            assertFalse(names(killed).contains(LIST));
            assertEquals(Map.of(1L, "one", 4L, "four"), contents(killed));
            assertEquals(Map.of(1L, "one", 4L, "four"), contents(killed), "and once more, from the list");
        }
    }

    /**
     * What counts is when a version was committed, not when it was staged.
     */
    @Test
    void theLastCommitWins() throws Exception {
        try (PackStorage storage = opened(root)) {
            StagedSave first = storage.stage(1L, bytes("staged first"));
            StagedSave second = storage.stage(1L, bytes("staged second"));
            storage.save(1L, bytes("saved"));
            second.commit();
            first.commit();

            assertEquals(Map.of(1L, "staged first"), contents(storage));
            assertEquals(Map.of(1L, "staged first"), contents(killed(root)));
        }
    }

    /**
     * The process may die at any byte of a save.
     */
    @Test
    void aSaveThatWasCutOffNeverHappened() throws Exception {
        long before;
        try (PackStorage storage = opened(root)) {
            storage.save(1L, bytes("version 1"));
            before = Files.size(root.resolve(PACK));
            storage.save(1L, bytes("version 2"));

            for (long length = before; length < Files.size(root.resolve(PACK)); length++) {
                Path killed = killed(root);
                try (RandomAccessFile file = new RandomAccessFile(killed.resolve(PACK).toFile(), "rw")) {
                    file.setLength(length);
                }
                try (MemoryLogger log = MemoryLogger.capture(); PackStorage recovered = opened(killed)) {
                    assertEquals(Map.of(1L, "version 1"), contents(recovered));
                    assertEquals(before, Files.size(killed.resolve(PACK)));
                    assertEquals(length == before ? List.of() : List.of("Dropped the last " + (length - before)
                            + " bytes of " + killed.resolve(PACK) + ": a save that was cut off"), warnings(log));
                    recovered.save(2L, bytes("after"));
                }
                assertEquals(Map.of(1L, "version 1", 2L, "after"), contents(killed));
            }
        }
    }

    /**
     * After a power loss a file may be long enough and still hold zeros where nothing was written.
     */
    @Test
    void aSaveThatDidNotReachTheDiskNeverHappened() throws Exception {
        try (PackStorage storage = opened(root)) {
            storage.save(1L, bytes("version 1"));
            int second = (int) Files.size(root.resolve(PACK));
            storage.save(1L, bytes("version 2"));

            Path header = killed(root);
            overwrite(header.resolve(PACK), second, new byte[40]);
            assertEquals(Map.of(1L, "version 1"), contents(header));

            Path content = killed(root);
            overwrite(content.resolve(PACK), second + 40, new byte[16]);
            assertEquals(Map.of(1L, "version 1"), contents(content));
            assertEquals(second, Files.size(content.resolve(PACK)));
        }
    }

    @Test
    void aCommitWithoutItsContentNeverHappened() throws Exception {
        try (PackStorage storage = opened(root)) {
            storage.save(1L, bytes("version 1"));
            int staged = (int) Files.size(root.resolve(PACK));
            storage.stage(1L, bytes("version 2")).commit();
            storage.save(2L, bytes("after"));

            Path killed = killed(root);
            overwrite(killed.resolve(PACK), staged + 40, new byte[16]);

            assertEquals(Map.of(1L, "version 1", 2L, "after"), contents(killed));
        }
    }

    @Test
    void theFilesAfterADamagedPlaceAreFound() throws Exception {
        try (PackStorage storage = opened(root)) {
            storage.save(1L, bytes("one"));
            storage.save(2L, bytes("two"));
            storage.save(3L, bytes("three"));
            storage.stage(4L, bytes("four")).commit();
            Path killed = killed(root);
            damage(killed.resolve(PACK), 24 + 48);

            try (MemoryLogger log = MemoryLogger.capture()) {
                assertEquals(Map.of(1L, "one", 3L, "three", 4L, "four"), contents(killed));

                assertEquals(List.of("The segment " + killed.resolve(PACK) + " is damaged from byte 72 to 120: a file "
                        + "saved there is lost, or an older version of it is back"), warnings(log));
            }
            try (MemoryLogger log = MemoryLogger.capture()) {
                assertEquals(Map.of(1L, "one", 3L, "three", 4L, "four"), contents(killed));
                assertEquals(List.of(), warnings(log), "it is known now");
            }
        }
    }

    @Test
    void theFilesAreFoundWithoutTheLists() throws Exception {
        Map<Long, String> expected;
        try (PackStorage storage = opened(root, 200)) {
            for (long id = 1; id <= 9; id++) {
                storage.save(id % 5, bytes("contents of file no. " + id));
            }
            storage.stage(7L, bytes("seven")).commit();
            storage.delete(2L);
            expected = contents(storage);
        }
        byte[] list = Files.readAllBytes(root.resolve(LIST));
        for (String name : List.of(LIST, "000002.idx", "000003.idx", "000004.idx")) {
            Files.delete(root.resolve(name));
        }

        try (PackStorage storage = opened(root, 200)) {
            assertEquals(expected, contents(storage));
            assertArrayEquals(list, Files.readAllBytes(root.resolve(LIST)), "the list of a full segment is made again");
            assertFalse(names(root).contains("000004.idx"), "the last one is not full yet");
        }
    }

    @Test
    void aDamagedListIsUsedUpToTheDamage() throws Exception {
        try (PackStorage storage = opened(root, 200)) {
            for (long id = 1; id <= 5; id++) {
                storage.save(id, bytes("contents of file no. " + id));
            }
        }
        byte[] list = Files.readAllBytes(root.resolve(LIST));
        Map<Long, String> expected = contents(root);
        assertEquals(5, expected.size());

        for (int position : new int[]{0, 45, 119}) {
            damage(root.resolve(LIST), position);
            assertEquals(expected, contents(root));
            assertArrayEquals(list, Files.readAllBytes(root.resolve(LIST)));
        }
        for (int length : new int[]{0, 39, 40, 41, 80, 119}) {
            Files.write(root.resolve(LIST), java.util.Arrays.copyOf(list, length));
            assertEquals(expected, contents(root));
            assertArrayEquals(list, Files.readAllBytes(root.resolve(LIST)));
        }
    }

    /**
     * A file that was saved for sure is damaged, not missing, and no older version is given for it.
     */
    @Test
    void aFileInTheListIsNotForgotten() throws Exception {
        try (PackStorage storage = opened(root)) {
            storage.save(1L, bytes("version 1"));
            storage.save(1L, bytes("version 2"));
        }
        damage(root.resolve(PACK), Files.size(root.resolve(PACK)) - 16);

        try (PackStorage storage = opened(root)) {
            assertThrows(StorageFileDamagedException.class, () -> storage.readAsStream(1L));
        }

    }

    /**
     * A backup tool copies the files one by one: here the segment first, and its list and the next segment once the
     * storage has gone on.
     */
    @Test
    void aBackupOfAStorageInUseHasWhatWasThereBefore() throws Exception {
        Path backup = Files.createDirectory(tempDir.resolve("backup"));
        try (PackStorage storage = opened(root, 200)) {
            storage.save(1L, bytes("version 1"));
            storage.save(2L, bytes("version 1"));
            Files.copy(root.resolve(PACK), backup.resolve(PACK));
            storage.save(1L, bytes("version 2"));
            StagedSave staged = storage.stage(2L, bytes("version 2"));
            storage.save(3L, bytes("in the next segment"));
            staged.commit();
        }
        for (String name : List.of("storage.properties", LIST, "000002.pack", "000002.idx")) {
            Files.copy(root.resolve(name), backup.resolve(name));
        }

        try (MemoryLogger log = MemoryLogger.capture()) {
            assertEquals(Map.of(1L, "version 1", 2L, "version 1", 3L, "in the next segment"), contents(backup));
            assertEquals(List.of("The segment " + backup.resolve(PACK) + " ends before its list does: what was saved after "
                    + "byte 136 is missing"), warnings(log));
        }
        assertEquals(Map.of(1L, "version 2", 2L, "version 2", 3L, "in the next segment"), contents(root));
    }

    /**
     * The first entry that doesn't fit counts, and one that just fits is there.
     */
    @Test
    void aSegmentMayEndWithAnEntryOfItsList() throws Exception {
        try (PackStorage storage = opened(root)) {
            storage.save(1L, bytes("1"));
            storage.save(2L, bytes("2"));
        }
        try (RandomAccessFile file = new RandomAccessFile(root.resolve(PACK).toFile(), "rw")) {
            file.setLength(24 + 48);
        }
        damage(root.resolve(PACK), 24 + 40);

        try (PackStorage storage = opened(root)) {
            assertThrows(StorageFileDamagedException.class, () -> storage.readAsStream(1L));
            assertFalse(storage.isExists(2L));
            storage.save(3L, bytes("3"));
        }
        assertEquals(24 + 2 * 48, Files.size(root.resolve(PACK)));
    }

    /**
     * Somebody may store the segment of a storage in this storage. Its entries are found when the place around them is
     * damaged, but they are no files of this storage.
     */
    @Test
    void aStoredSegmentIsNotReadAsOne() throws Exception {
        try (PackStorage storage = opened(root)) {
            storage.save(1L, bytes("one"));
            storage.save(2L, new ByteArrayInputStream(Files.readAllBytes(root.resolve(PACK))));
            storage.save(3L, bytes("three"));
            storage.delete(1L);
            Path killed = killed(root);
            damage(killed.resolve(PACK), 24 + 48);

            assertEquals(Map.of(3L, "three"), contents(killed));
        }
    }

    @Test
    void aLargeDamagedPlaceIsPassedQuickly() throws Exception {
        try (PackStorage storage = opened(root)) {
            storage.save(1L, bytes("one"));
            storage.save(2L, new TestStreams.PseudoRandomInputStream(1024 * 1024, 5));
            storage.save(3L, bytes("three"));
            Path killed = killed(root);
            damage(killed.resolve(PACK), 24 + 48 + 40 + 500_000);

            assertEquals(Map.of(1L, "one", 3L, "three"), contents(killed));
        }
    }

    @Test
    void theRestOfAKilledProcessIsDeleted() throws Exception {
        opened(root).close();
        Files.write(root.resolve("000002.pack.tmp"), new byte[3]);
        Files.write(root.resolve("some.tmp"), new byte[3]);
        Files.write(root.resolve("mine.txt"), new byte[3]);
        Files.write(root.resolve("7.pack"), new byte[3]);

        opened(root).close();

        assertEquals(java.util.Set.of("storage.properties", "storage.lock", PACK, LIST, "mine.txt", "7.pack"), names(root));
    }

    @Test
    void aRootWithoutSegmentsIsAnEmptyStorage() throws Exception {
        opened(root).close();
        Files.delete(root.resolve(PACK));
        Files.delete(root.resolve(LIST));

        assertEquals(Map.of(), contents(root));
    }

    @Test
    void aSegmentWithAnotherHeaderIsRefused() throws Exception {
        opened(root).close();
        byte[] header = Files.readAllBytes(root.resolve(PACK));
        assertEquals("NANOPACK", new String(header, 0, 8, StandardCharsets.US_ASCII));

        for (int position = 0; position < 24; position++) {
            damage(root.resolve(PACK), position);
            assertRefused(PACK);
            Files.write(root.resolve(PACK), header);
        }
        Files.write(root.resolve(PACK), new byte[0]);
        assertRefused(PACK);
        Files.write(root.resolve(PACK), header);
        Files.move(root.resolve(PACK), root.resolve("000002.pack"));
        assertRefused("000002.pack");
    }

    private void assertRefused(String name) {
        StorageException e = assertThrows(StorageException.class, () -> opened(root));
        assertEquals("Can't open the storage in " + root, e.getMessage());
        assertEquals(root.resolve(name) + " is damaged or not a segment of a PackStorage", e.getCause().getMessage());
    }

    /**
     * The list only saves time, so a full disk doesn't stop the storage.
     */
    @Test
    void aListThatCantBeWrittenIsNoFailure() throws Exception {
        try (PackStorage storage = opened(root)) {
            storage.save(1L, bytes("one"));
            Files.createDirectory(root.resolve(LIST));
            try (MemoryLogger log = MemoryLogger.capture()) {
                storage.close();
                assertEquals(List.of("Can't write " + root.resolve(LIST) + ", the list of a segment: the storage reads "
                        + "the whole segment when it is opened"), warnings(log));
            }
        }
        IOException e = (IOException) assertThrows(StorageException.class, () -> opened(root)).getCause();
        assertFalse(e instanceof java.nio.file.NoSuchFileException);
    }

    @Test
    void theSegmentsAreReadInTheirOrder() throws Exception {
        try (PackStorage storage = opened(root, 100)) {
            for (int i = 1; i <= 25; i++) {
                storage.save(1L, bytes("version " + i + " of a file that fills a segment"));
            }
            assertTrue(names(root).contains("000013.pack"));
        }
        assertEquals(Map.of(1L, "version 25 of a file that fills a segment"), contents(root));
    }
}
