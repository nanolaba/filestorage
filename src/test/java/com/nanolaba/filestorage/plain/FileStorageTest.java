package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.TestStreams.BrokenInputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledOnOs;
import org.junit.jupiter.api.condition.OS;

import java.io.ByteArrayInputStream;
import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.nanolaba.filestorage.TestStreams.KB;
import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class FileStorageTest extends AbstractStorageTest<FileStorage> {

    @Override
    protected FileStorage createStorage(Path dir) throws Exception {
        FileStorage storage = FileStorageStatisticsTest.tracked(dir, Clock.systemUTC());
        storage.setSyncOnSave(false); // most of the time of a save; FileStorageDurabilityTest checks it
        return storage;
    }

    /**
     * A storage set up as by default: without statistics, it reads them from the disk.
     */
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
        storage.close();

        IStorageInfo info = fileStorage(tempDir).getStorageInfo();

        assertEquals(2L, info.getFileCount());
        assertEquals(8L, info.getTotalSize());
    }

    @Test
    void concurrentSavesKeepStorageInfoExact() throws Exception {
        inParallel(2000, id -> storage.save(id, bytes("123")));

        assertEquals(2000L, storage.getStorageInfo().getFileCount());
        assertEquals(6000L, storage.getStorageInfo().getTotalSize());
        storage.close();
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
    void forEachIdSkipsWhatIsNotADataFile() throws Exception {
        storage.save(1234L, bytes("1"));
        Files.writeString(tempDir.resolve("notes.dt"), "not an id");
        Files.writeString(tempDir.resolve("0012.dt"), "not where id 12 lives");
        Files.createDirectories(tempDir.resolve("12"));
        Files.writeString(tempDir.resolve("12/3.dt"), "laid out in groups of 2");
        Files.writeString(tempDir.resolve("123/5.dt.3k2j.tmp"), "a save under way");
        Files.writeString(tempDir.resolve("123/6.gz"), "another extension");

        List<Long> ids = new ArrayList<>();
        storage.forEachId(ids::add);

        assertEquals(List.of(1234L), ids);
    }

    @Test
    void aStagedFileIsCountedWhenItIsCommitted() throws Exception {
        storage.save(1L, bytes("12345"));
        StagedSave staged = storage.stage(1L, bytes("12"));
        StagedSave stagedNew = storage.stage(2L, bytes("123"));

        assertEquals(1L, storage.getStorageInfo().getFileCount());
        assertEquals(5L, storage.getStorageInfo().getTotalSize());

        staged.commit();
        stagedNew.commit();

        assertEquals(2L, storage.getStorageInfo().getFileCount());
        assertEquals(5L, storage.getStorageInfo().getTotalSize());
    }

    @Test
    void aDiscardedFileLeavesNoTemporaryFile() throws Exception {
        storage.save(1234L, bytes("1"));

        storage.stage(1234L, bytes("2")).discard();
        storage.stage(5678L, bytes("3")).close();

        assertEquals(List.of("123/4.dt"), filesIn(tempDir));
    }

    /**
     * Windows refuses to rename over a file that java.io holds open, as an antivirus may.
     */
    @Test
    @EnabledOnOs(OS.WINDOWS)
    void aFailedCommitLeavesThePreviousVersionAndCanBeDiscarded() throws Exception {
        storage.save(1L, bytes("version 1"));
        StagedSave staged = storage.stage(1L, bytes("version 2"));

        try (FileInputStream held = new FileInputStream(tempDir.resolve("1.dt").toFile())) {
            assertThrows(StorageException.class, staged::commit);
        }

        assertEquals("version 1", text(storage.readAsStream(1L)));
        staged.discard();
        assertEquals(List.of("1.dt"), filesIn(tempDir));
    }

    /**
     * Without statistics a save writes only the file, not info.properties as well.
     */
    @Test
    void withoutStatisticsTheCountsChangeOnlyOnRebuild() throws Exception {
        Path root = tempDir.resolve("untracked");
        FileStorage storage = fileStorage(root);

        storage.save(1L, bytes("12345"));
        storage.save(2L, bytes("123"));
        storage.save(2L, bytes("1"));
        storage.delete(1L);

        assertEquals(0L, storage.getStorageInfo().getFileCount());
        assertFalse(Files.exists(root.resolve("info.properties")), "the statistics were written");
        assertEquals("1", text(storage.readAsStream(2L)));
        assertFalse(storage.isExists(1L));

        storage.rebuild();

        assertEquals(1L, storage.getStorageInfo().getFileCount());
        assertEquals(1L, storage.getStorageInfo().getTotalSize());
    }

    /**
     * Logs a warning: info.properties can't be replaced while a directory has its name.
     */
    @Test
    void saveSucceedsWhenTheStatisticsCantBeWritten() throws Exception {
        Files.createDirectory(tempDir.resolve("info.properties"));

        storage.save(1L, bytes("123"));

        assertEquals("123", text(storage.readAsStream(1L)));
        assertEquals(1L, storage.getStorageInfo().getFileCount());
        assertDoesNotThrow(FileStorageStatisticsTest.info(storage)::flush);
        assertEquals(1L, storage.getStorageInfo().getFileCount());
        Files.delete(tempDir.resolve("info.properties")); // close() writes them then, without waiting for the rename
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

    /**
     * Windows refuses to open a directory as a file: a failure to read, not a missing file.
     */
    @Test
    @EnabledOnOs(OS.WINDOWS)
    void aFileThatCantBeOpenedIsNotReportedMissing() throws Exception {
        Files.createDirectory(tempDir.resolve("7.dt"));

        StorageException e = assertThrows(StorageException.class, () -> storage.readAsStream(7L));

        assertFalse(e instanceof StorageFileNotFoundException, "the file exists: " + e);
    }

    @Test
    void theEndOfAFileThatCantBeReadIsNotReportedMissing() throws Exception {
        Files.createDirectory(tempDir.resolve("7.dt"));

        StorageException e = assertThrows(StorageException.class, () -> storage.readTail(7L, 4));

        assertFalse(e instanceof StorageFileNotFoundException, "there is something in its place: " + e);
        assertEquals("Can't read the end of file for id '7'", e.getMessage());
        assertEquals(7L, e.getFileId());
    }

    @Test
    void bufferSizeMustBePositive() {
        assertThrows(IllegalArgumentException.class, () -> storage.setBufferSize(0));
    }

    @Test
    void theLayoutSettingsMustGiveValidFileNames() {
        FileStorage storage = new FileStorage();

        assertThrows(IllegalArgumentException.class, () -> storage.setMaxSubdirNameLength(0));
        assertThrows(IllegalArgumentException.class, () -> storage.setDatafileExtension(null));
        assertThrows(IllegalArgumentException.class, () -> storage.setDatafileExtension(""));
        assertThrows(IllegalArgumentException.class, () -> storage.setDatafileExtension(".gz"));
        // Windows drops a dot or a space at the end of a name: "123." would be the directory "123".
        assertThrows(IllegalArgumentException.class, () -> storage.setDatafileExtension("gz."));
        assertThrows(IllegalArgumentException.class, () -> storage.setDatafileExtension("gz "));
        assertThrows(IllegalArgumentException.class, () -> storage.setDatafileExtension("a/gz"));
        assertThrows(IllegalArgumentException.class, () -> storage.setDatafileExtension("a\\gz"));
        storage.setDatafileExtension("tar.gz");
    }

    @Test
    void aStorageSetUpForAnotherExtensionIsRefused() throws Exception {
        storage.save(1L, bytes("a"));

        StorageException e = assertThrows(StorageException.class, () -> fileStorage(tempDir, "gz", 3));

        assertTrue(e.getMessage().contains("*.dt") && e.getMessage().contains("*.gz"), e.getMessage());
    }

    @Test
    void aStorageSetUpForAnotherGroupLengthIsRefused() throws Exception {
        storage.save(1L, bytes("a"));

        assertThrows(StorageException.class, () -> fileStorage(tempDir, "dt", 2));
    }

    @Test
    void anEmptyStorageIsRefusedToo() throws Exception {
        Path root = tempDir.resolve("empty");
        fileStorage(root, "gz", 3);

        assertThrows(StorageException.class, () -> fileStorage(root, "dt", 3));
    }

    @Test
    void aStorageWrittenByEarlierVersionsIsCheckedAgainstItsFiles() throws Exception {
        Path root = tempDir.resolve("old");
        Files.createDirectories(root.resolve("123/456"));
        Files.writeString(root.resolve("123/456/7.gz"), "a");

        assertThrows(StorageException.class, () -> fileStorage(root, "dt", 3));
        assertThrows(StorageException.class, () -> fileStorage(root, "gz", 2));

        fileStorage(root, "gz", 3);
        assertThrows(StorageException.class, () -> fileStorage(root, "dt", 3), "once its layout is kept");
    }

    @Test
    void temporaryFilesDontTellTheLayout() throws Exception {
        Path root = tempDir.resolve("old");
        Files.createDirectories(root.resolve("123"));
        Files.writeString(root.resolve("4.gz.1a2b.tmp"), "a");
        Files.writeString(root.resolve("123/5.dt"), "b");

        assertEquals("b", text(fileStorage(root, "dt", 3).readAsStream(1235L)));
    }

    @Test
    void aMissingRootIsCreatedByDefault() throws Exception {
        Path root = tempDir.resolve("new");

        fileStorage(root).save(1L, bytes("a"));

        assertEquals("a", Files.readString(root.resolve("1.dt")));
    }

    @Test
    void aMissingRootIsRefusedWhenItMustExist() {
        Path root = tempDir.resolve("misspelt");
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(root.toString());
        storage.setCreateRootDirectory(false);

        assertThrows(StorageException.class, storage::init);
        assertFalse(Files.exists(root));
    }

    private static FileStorage fileStorage(Path dir, String extension, int groupLength) throws Exception {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(dir.toString());
        storage.setDatafileExtension(extension);
        storage.setMaxSubdirNameLength(groupLength);
        storage.init();
        return storage;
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

    /**
     * A process killed while it saves leaves its temporary file behind.
     */
    @Test
    void rebuildDeletesTheTemporaryFilesOfInterruptedSaves() throws Exception {
        storage.save(1234L, bytes("1"));
        Path stale = temporaryFile("123/4.dt.3k2j.tmp", Duration.ofDays(2));
        Path staleOfConverter = temporaryFile("123/5.gz.tmp", Duration.ofDays(2));
        Path staleLayout = temporaryFile("storage.properties.3k2l.tmp", Duration.ofDays(2));
        Path saving = temporaryFile("123/4.dt.3k2k.tmp", Duration.ofMinutes(10));
        Path notOurs = temporaryFile("notes.tmp", Duration.ofDays(2));

        storage.rebuild();

        assertFalse(Files.exists(stale));
        assertFalse(Files.exists(staleOfConverter));
        assertFalse(Files.exists(staleLayout));
        assertTrue(Files.exists(saving), "a save may still write it");
        assertTrue(Files.exists(notOurs));
        assertEquals("1", text(storage.readAsStream(1234L)));
        assertEquals(1L, storage.getStorageInfo().getFileCount());
    }

    @Test
    void theAgeOfTheTemporaryFilesToDeleteIsSet() throws Exception {
        Path temp = temporaryFile("1.dt.3k2j.tmp", Duration.ofMinutes(10));

        storage.setTemporaryFileMaxAge(Duration.ofMinutes(5));
        storage.rebuild();

        assertFalse(Files.exists(temp));
    }

    /**
     * The clock of the statistics dates only the statistics: set ahead, it must not make a save under way look
     * abandoned.
     */
    @Test
    void aClockAheadDoesNotDeleteTheTemporaryFilesOfSaves() throws Exception {
        Path saving = temporaryFile("1.dt.3k2j.tmp", Duration.ofMinutes(10));
        FileStorage ahead = new FileStorage();
        ahead.setRootDirectory(tempDir.toString());
        ahead.setClock(Clock.offset(Clock.systemUTC(), Duration.ofDays(2)));
        ahead.init();

        ahead.rebuild();

        assertTrue(Files.exists(saving), "a save may still write it");
    }

    private Path temporaryFile(String name, Duration age) throws IOException {
        Path file = tempDir.resolve(name);
        Files.createDirectories(file.getParent());
        Files.writeString(file, "part of a file");
        Files.setLastModifiedTime(file, FileTime.from(Instant.now().minus(age)));
        return file;
    }

    @Test
    void rebuildOfAnEmptyStorageResetsTheCounts() throws Exception {
        Files.writeString(tempDir.resolve("info.properties"), "size=10\ntotalsize=100\n");

        fileStorage(tempDir).rebuild();

        IStorageInfo info = fileStorage(tempDir).getStorageInfo();
        assertEquals(0L, info.getFileCount());
        assertEquals(0L, info.getTotalSize());
    }

    /**
     * After a power loss a file that was only renamed may be empty: the data must reach the disk before the rename,
     * the new name after it.
     */
    @Test
    void theDataReachesTheDiskBeforeItReplacesThePreviousVersion() throws Exception {
        SyncRecordingStorage storage = syncRecordingStorage();

        storage.save(1L, bytes("version 1"));
        storage.save(1L, bytes("version 2"));

        assertEquals(List.of(
                "file of 9 bytes, the target holds nothing",
                "directory <root>, the target holds version 1",
                "file of 9 bytes, the target holds version 1",
                "directory <root>, the target holds version 2"), storage.events);
    }

    @Test
    void onlyTheDirectoryOfTheFileIsForcedWhenItExists() throws Exception {
        SyncRecordingStorage storage = syncRecordingStorage();

        storage.save(1234567L, bytes("a"));
        storage.events.clear();
        storage.save(1234568L, bytes("b"));

        assertEquals(List.of(
                "file of 1 bytes, the target holds nothing",
                "directory 123/456, the target holds b"), storage.events);
    }

    @Test
    void theDirectoriesCreatedForAFileReachTheDisk() throws Exception {
        SyncRecordingStorage storage = syncRecordingStorage();

        storage.save(1234567L, bytes("a"));

        assertEquals(List.of(
                "file of 1 bytes, the target holds nothing",
                "directory 123/456, the target holds a",
                "directory 123, the target holds a",
                "directory <root>, the target holds a"), storage.events);
    }

    @Test
    void nothingIsForcedWhenSyncIsOff() throws Exception {
        SyncRecordingStorage storage = syncRecordingStorage();
        storage.setSyncOnSave(false);

        storage.save(1234567L, bytes("a"));

        assertEquals(List.of(), storage.events);
        assertEquals("a", text(storage.readAsStream(1234567L)));
    }

    private SyncRecordingStorage syncRecordingStorage() throws Exception {
        SyncRecordingStorage storage = new SyncRecordingStorage(tempDir);
        storage.setRootDirectory(tempDir.toString());
        storage.init();
        return storage;
    }

    /**
     * Records what is on the disk each time the storage forces a file or a directory to it.
     */
    private static final class SyncRecordingStorage extends FileStorage {

        final List<String> events = new ArrayList<>();
        private final Path root;
        private Path target;

        SyncRecordingStorage(Path root) {
            this.root = root;
        }

        @Override
        public SaveResult save(Long id, InputStream in) throws StorageException {
            target = getFileForId(getRootDirectory(), id).toPath();
            return super.save(id, in);
        }

        @Override
        protected void forceFile(FileChannel channel) throws IOException {
            events.add("file of " + channel.size() + " bytes, the target holds " + target());
            super.forceFile(channel);
        }

        @Override
        protected void forceDirectory(Path directory) throws IOException {
            String name = Files.isSameFile(directory, root) ? "<root>"
                    : root.relativize(directory).toString().replace('\\', '/');
            events.add("directory " + name + ", the target holds " + target());
            super.forceDirectory(directory);
        }

        private String target() throws IOException {
            return Files.exists(target) ? Files.readString(target) : "nothing";
        }
    }

    private static byte[] filled(int size, byte value) {
        byte[] bytes = new byte[size];
        Arrays.fill(bytes, value);
        return bytes;
    }

    /**
     * The files of the storage but its statistics and layout.
     */
    private static List<String> filesIn(Path dir) throws IOException {
        try (Stream<Path> files = Files.walk(dir)) {
            return files.filter(Files::isRegularFile)
                    .filter(p -> !p.getFileName().toString().equals("info.properties"))
                    .filter(p -> !p.getFileName().toString().equals(StorageLayout.FILENAME))
                    .map(p -> dir.relativize(p).toString().replace('\\', '/'))
                    .sorted()
                    .collect(Collectors.toList());
        }
    }
}
