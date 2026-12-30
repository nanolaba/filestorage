package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.plain.PackRoots.contents;
import static com.nanolaba.filestorage.plain.PackRoots.damage;
import static com.nanolaba.filestorage.plain.PackRoots.opened;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * What a reader sees while the last entry is being written or when the writer takes it back.
 */
class ReadOnlyPackStorageRollbackTest {

    @TempDir
    Path root;

    private static final class FailingDisk extends PackDisk {

        final IOException failure = new IOException("can't force");
        ReadOnlyPackStorage reader;
        Map<Long, String> seen;
        long length;

        @Override
        void force(RandomAccessFile file) throws IOException {
            if (reader != null) {
                length = file.length();
                seen = assertDoesNotThrow(() -> contents(reader));
                reader = null;
                throw failure;
            }
        }
    }

    /**
     * File 1 is in the first segment. Its replacement or delete is whole in the second one before the force fails.
     */
    private ReadOnlyPackStorage failedChange(PackStorage writer, FailingDisk disk, boolean delete) throws Exception {
        writer.disk = disk;
        writer.setSyncOnSave(true);
        writer.setSegmentSize(24 + 56 + 48);
        writer.init();
        writer.save(1L, bytes("first version"));
        writer.save(1L, bytes("old"));
        writer.save(2L, bytes("two"));
        Path second = root.resolve("000002.pack");
        long before = Files.size(second);
        ReadOnlyPackStorage reader = PackRoots.reader(root);
        disk.reader = reader;
        if (delete) {
            assertSame(disk.failure, assertThrows(StorageException.class, () -> writer.delete(1L)).getCause());
            assertEquals(Map.of(2L, "two"), disk.seen);
        } else {
            assertSame(disk.failure, assertThrows(StorageException.class,
                    () -> writer.save(1L, bytes("changed"))).getCause());
            assertEquals(Map.of(1L, "changed", 2L, "two"), disk.seen);
        }
        assertEquals(before, Files.size(second));
        return reader;
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aShorterSegmentBringsTheOldVersionBack(boolean delete) throws Exception {
        try (PackStorage writer = PackRoots.storage(root)) {
            ReadOnlyPackStorage reader = failedChange(writer, new FailingDisk(), delete);

            assertEquals(3L, reader.size(1L));
            assertEquals(Map.of(1L, "old", 2L, "two"), contents(reader));
            writer.save(3L, bytes("three"));
            assertEquals("three", text(reader.readAsStream(3L)));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void anotherEntryOfTheSameSizeTakesThePlaceOfTheFailedOne(boolean delete) throws Exception {
        try (PackStorage writer = PackRoots.storage(root)) {
            FailingDisk disk = new FailingDisk();
            ReadOnlyPackStorage reader = failedChange(writer, disk, delete);
            String replacement = delete ? "" : "changed";
            writer.save(3L, bytes(replacement));
            assertEquals(disk.length, Files.size(root.resolve("000002.pack")));

            assertEquals(3L, reader.getStorageInfo().getFileCount());
            assertEquals(Map.of(1L, "old", 2L, "two", 3L, replacement), contents(reader));
            writer.delete(2L);
            assertEquals(Map.of(1L, "old", 3L, replacement), contents(reader));
        }
    }

    /**
     * A failed append is replaced by two entries of the same total size. The reader has buffered the old header
     * but gets the rest of the bytes after the replacement.
     */
    @Test
    void aWithdrawnHeaderDoesNotHideTheFirstReplacement() throws Exception {
        try (PackStorage writer = opened(root)) {
            writer.save(1L, bytes("old"));
            Path file = root.resolve("000001.pack");
            int start = (int) Files.size(file);
            writer.save(1L, bytes("new"));
            writer.save(2L, bytes("two"));
            PackSegment segment = PackSegment.open(file);
            byte[] mixed = Files.readAllBytes(file);
            byte[] content = Arrays.copyOfRange(mixed, start + PackEntry.HEADER_SIZE, mixed.length);
            content[0] ^= 1;
            byte[] withdrawn = PackEntry.content(PackEntry.Kind.FILE, 3L, start, content).encode(segment.salt());
            System.arraycopy(withdrawn, 0, mixed, start, PackEntry.HEADER_SIZE);

            List<PackEntry> entries = new ArrayList<>();
            try (FileChannel channel = FileChannel.open(file); MemoryLogger log = MemoryLogger.capture()) {
                segment.new Tail().read(channel, new ByteArrayInputStream(mixed, start, mixed.length - start),
                        start, mixed.length, entries);
                assertEquals(List.of(1L, 2L), entries.stream().map(PackEntry::id).toList());
                assertEquals(List.of(), warnings(log));
            }
        }
    }

    @Test
    void theReaderWaitsForTheWholeEntry() throws Exception {
        try (PackStorage writer = opened(root)) {
            writer.save(1L, bytes("old"));
            ReadOnlyPackStorage reader = PackRoots.reader(root);
            Path file = root.resolve("000001.pack");
            int offset = (int) Files.size(file);
            writer.save(1L, bytes("new"));
            byte[] whole = Files.readAllBytes(file);

            try (MemoryLogger log = MemoryLogger.capture()) {
                for (int length : new int[]{offset + 1, offset + PackEntry.HEADER_SIZE + 1}) {
                    Files.write(file, Arrays.copyOf(whole, length));
                    assertEquals(Map.of(1L, "old"), contents(reader));
                }
                Files.write(file, whole);
                for (int position : new int[]{offset, offset + PackEntry.HEADER_SIZE}) {
                    damage(file, position);
                    assertEquals(Map.of(1L, "old"), contents(reader));
                    assertEquals(Map.of(1L, "old"), contents(PackRoots.reader(root)));
                    damage(file, position);
                }
                assertEquals(Map.of(1L, "new"), contents(reader));
                assertEquals(List.of(), warnings(log));
            }
        }
    }

    private static List<String> warnings(MemoryLogger log) {
        return log.getEntries().stream().filter(entry -> entry.getLevel() == LogEntry.LogEntryLevel.WARN)
                .map(LogEntry::getFormattedMessage).toList();
    }

    /**
     * Entries are written one after another, so one that is not whole though the next one is will never be.
     */
    @ParameterizedTest
    @ValueSource(ints = {0, PackEntry.HEADER_SIZE})
    void aDamagedEntryDoesNotHideTheNextOnes(int position) throws Exception {
        try (PackStorage writer = opened(root)) {
            writer.save(1L, bytes("old"));
            ReadOnlyPackStorage reader = PackRoots.reader(root);
            writer.save(1L, bytes("new"));
            writer.save(2L, bytes("two"));
            Path file = root.resolve("000001.pack");
            damage(file, 24 + 48 + position);
            String warning = "The segment " + file + " is damaged from byte 72 to 120: a file saved there is lost, or an "
                    + "older version of it is back";

            try (MemoryLogger log = MemoryLogger.capture()) {
                assertEquals(Map.of(1L, "old", 2L, "two"), contents(reader));
                writer.save(3L, bytes("three"));
                assertEquals(Map.of(1L, "old", 2L, "two", 3L, "three"), contents(reader));
                assertEquals(List.of(warning), warnings(log), "once");
                assertEquals(Map.of(1L, "old", 2L, "two", 3L, "three"), contents(PackRoots.reader(root)));
                assertEquals(List.of(warning, warning), warnings(log));
            }
        }
    }

    @Test
    void theCommitOfADamagedFileIsPassedToo() throws Exception {
        try (PackStorage writer = opened(root)) {
            writer.save(1L, bytes("old"));
            writer.stage(1L, bytes("new")).commit();
            damage(root.resolve("000001.pack"), 24 + 48 + PackEntry.HEADER_SIZE);
            ReadOnlyPackStorage reader = PackRoots.reader(root);
            assertEquals(Map.of(1L, "old"), contents(reader));

            writer.save(2L, bytes("two"));
            assertEquals(Map.of(1L, "old", 2L, "two"), contents(reader));
        }
    }

    /**
     * The reader can't see any more that the last entry it read was withdrawn: the whole segment is gone.
     */
    @Test
    void theOldVersionComesBackThoughTheSegmentOfTheWithdrawnOneIsGone() throws Exception {
        FailingDisk disk = new FailingDisk();
        ReadOnlyPackStorage reader;
        int twoFiles = 24 + 2 * 48;
        try (PackStorage writer = PackRoots.storage(root)) {
            writer.disk = disk;
            writer.setSyncOnSave(true);
            writer.setSegmentSize(twoFiles);
            writer.init();
            writer.save(1L, bytes("old"));
            writer.save(2L, bytes("two"));
            writer.save(3L, bytes("three"));
            reader = PackRoots.reader(root);
            disk.reader = reader;
            assertThrows(StorageException.class, () -> writer.save(1L, bytes("new")));
            assertEquals(Map.of(1L, "new", 2L, "two", 3L, "three"), disk.seen);
        }
        // After a failure of the disk nothing is compacted until the storage is opened again.
        try (PackStorage writer = opened(root, twoFiles)) {
            writer.delete(3L);
            writer.save(4L, bytes("four"));
            writer.save(5L, bytes("five"));
            writer.rebuild();
            assertFalse(Files.exists(root.resolve("000002.pack")));

            assertEquals(Map.of(1L, "old", 2L, "two", 4L, "four", 5L, "five"), contents(reader));
        }
    }

    @Test
    void aCommitCanReferToAnEntryTheReaderAlreadyPassed() throws Exception {
        try (PackStorage writer = opened(root)) {
            writer.stage(1L, bytes("old")).commit();
        }
        // The list ends at the staged file, before its commit.
        try (RandomAccessFile list = new RandomAccessFile(root.resolve("000001.idx").toFile(), "rw")) {
            list.setLength(PackEntry.HEADER_SIZE);
        }
        try (PackStorage writer = opened(root)) {
            ReadOnlyPackStorage reader = PackRoots.reader(root);
            StagedSave staged = writer.stage(1L, bytes("new"));
            assertEquals("old", text(reader.readAsStream(1L)));
            staged.commit();
            assertEquals("new", text(reader.readAsStream(1L)));
        }
    }
}
