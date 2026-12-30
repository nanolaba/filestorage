package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.channels.FileChannel;
import java.nio.file.AccessDeniedException;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static com.nanolaba.filestorage.plain.PackRoots.names;
import static com.nanolaba.filestorage.plain.PackRoots.overwrite;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ReadOnlyPackStorageRaceTest {

    @TempDir
    Path root;

    @AutoClose
    private PackStorage writer;

    private final ReadOnlyPackStorage reader = new ReadOnlyPackStorage();
    private Path first;
    private Executable beforeList;
    private Executable afterList;
    private Executable beforeOpen;
    private int listings;

    @BeforeEach
    void open() throws StorageException {
        // Three files of up to eight bytes fill a segment.
        writer = PackRoots.opened(root, 24 + 3 * 48);
        first = root.resolve("000001.pack");
        reader.setRootDirectory(root.toString());
        reader.disk = new PackDisk() {
            @Override
            List<Path> list(Path root) throws IOException {
                listings++;
                if (beforeList != null) {
                    assertDoesNotThrow(beforeList);
                    beforeList = null;
                }
                List<Path> files = super.list(root);
                if (afterList != null) {
                    assertDoesNotThrow(afterList);
                    afterList = null;
                }
                return files;
            }

            @Override
            FileChannel open(Path file) throws IOException {
                if (beforeOpen != null) {
                    assertDoesNotThrow(beforeOpen);
                    beforeOpen = null;
                }
                return super.open(file);
            }
        };
    }

    @Test
    void unchangedAndGrowingLogsKeepTheSameIndex() throws Exception {
        writer.save(1L, bytes("one"));
        PackFollower log = new PackFollower(root, new PackDisk());
        PackContents contents = log.refresh();
        assertSame(contents, log.refresh());
        writer.save(2L, bytes("two"));
        assertSame(contents, log.refresh());
        assertEquals(2, contents.index.size());
    }

    @Test
    void aListingDuringTwoRolloversMissesTheMiddleSegment() throws Exception {
        for (long id = 1; id <= 6; id++) {
            writer.save(id, bytes("old"));
        }
        writer.save(5L, bytes("new"));
        reader.disk = new PackDisk() {
            boolean first = true;

            @Override
            List<Path> list(Path root) throws IOException {
                List<Path> files = super.list(root);
                if (first) {
                    first = false;
                    files.remove(root.resolve("000002.pack"));
                }
                return files;
            }
        };
        reader.init();

        assertTrue(reader.isExists(4L));
        assertEquals("new", text(reader.readAsStream(5L)));
    }

    @Test
    void aDamagedEntryIsPassedOnceTheNextOneIsWhole() throws Exception {
        writer.save(1L, bytes("one"));
        reader.init();
        long offset = Files.size(first);
        writer.save(2L, bytes("two"));
        PackRoots.damage(first, offset);
        assertFalse(reader.isExists(2L), "it may still be written");

        writer.save(3L, bytes("three"));
        assertTrue(reader.isExists(3L));
        assertFalse(reader.isExists(2L));
        writer.save(4L, bytes("four"));
        assertEquals("four", text(reader.readAsStream(4L)));
    }

    @ParameterizedTest
    @CsvSource({"false, false", "true, false", "false, true", "true, true"})
    void aNewListAlsoKnowsADamagedEntryInTheMiddle(boolean delete, boolean readDuringRollover) throws Exception {
        writer.save(1L, bytes("old"));
        reader.init();
        long offset = Files.size(first);
        if (delete) {
            writer.delete(1L);
        } else {
            writer.save(1L, bytes("new"));
        }
        writer.save(2L, bytes("the second"));
        PackRoots.damage(first, delete ? offset : offset + PackEntry.HEADER_SIZE);
        assertEquals("the second", text(reader.readAsStream(2L)));
        assertEquals("old", text(reader.readAsStream(1L)));

        if (readDuringRollover) {
            readBeforeTheListIsWritten();
        }
        writer.save(3L, bytes("three"));
        assertTrue(Files.exists(root.resolve("000001.idx")));
        assertEquals("three", text(reader.readAsStream(3L)));
        if (delete) {
            assertFalse(reader.isExists(1L));
        } else {
            assertThrows(StorageFileDamagedException.class, () -> reader.readAsStream(1L));
        }
    }

    private void readBeforeTheListIsWritten() {
        // The next segment is visible before the writer has written the list of the first one.
        writer.disk.directorySync = new DirectorySync() {
            @Override
            void force(Path directory) {
                assertFalse(Files.exists(root.resolve("000001.idx")));
                assertDoesNotThrow(() -> reader.isExists(1L));
            }
        };
    }

    @Test
    void theListWrittenOnCloseAlsoAccountsForASkippedDelete() throws Exception {
        writer.save(1L, bytes("one"));
        reader.init();
        long offset = Files.size(first);
        writer.delete(1L);
        writer.save(2L, bytes("two"));
        PackRoots.damage(first, offset);
        assertTrue(reader.isExists(2L));
        assertTrue(reader.isExists(1L));

        writer.close();
        assertFalse(reader.isExists(1L));
    }

    /**
     * Before every read the list is asked about while something is missing in the segment, and it can have megabytes.
     */
    @Test
    void onlyAListThatHasGrownIsReadAgain() throws Exception {
        writer.save(1L, bytes("one"));
        writer.save(2L, bytes("two"));
        writer.close();
        Path file = root.resolve("000001.idx");
        byte[] list = Files.readAllBytes(file);
        PackRoots.damage(file, PackEntry.HEADER_SIZE);
        PackSegment.Tail tail = PackSegment.open(first).new Tail();
        tail.next(false);

        Files.write(file, list);
        assertFalse(tail.listGrew(), "the same length: its entries are not looked at");
        Files.write(file, Arrays.copyOf(list, list.length + PackEntry.HEADER_SIZE));
        assertTrue(tail.listGrew());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void aDamagedEntryAtTheEndOfAFullSegmentIsKnownFromItsList(boolean readDuringRollover) throws Exception {
        writer.save(1L, bytes("one"));
        writer.save(2L, bytes("two"));
        reader.init();
        long offset = Files.size(first);
        writer.save(3L, bytes("three"));
        PackRoots.damage(first, offset);
        assertFalse(reader.isExists(3L));

        if (readDuringRollover) {
            readBeforeTheListIsWritten();
        }
        writer.save(4L, bytes("four"));
        assertEquals("four", text(reader.readAsStream(4L)));
        assertTrue(reader.isExists(3L));
        assertThrows(StorageFileDamagedException.class, () -> reader.readAsStream(3L));
    }

    @Test
    void theLastWriteBeforeANewSegmentIsSeenToo() throws Exception {
        writer.save(1L, bytes("one"));
        writer.save(2L, bytes("two"));
        reader.init();
        beforeList = () -> {
            writer.save(3L, bytes("last"));
            writer.save(4L, bytes("next"));
        };

        Set<Long> ids = new HashSet<>();
        reader.forEachId(ids::add);

        assertEquals(Set.of(1L, 2L, 3L, 4L), ids);
        assertTrue(Files.exists(root.resolve("000002.pack")));
        assertEquals("last", text(reader.readAsStream(3L)));
        assertEquals("next", text(reader.readAsStream(4L)));
    }

    @Test
    void theNextSegmentMayHaveSkippedSeveralNumbers() throws Exception {
        writer.save(1L, bytes("one"));
        writer.save(2L, bytes("two"));
        writer.save(3L, bytes("three"));
        reader.init();

        for (int version = 1; version <= 10; version++) {
            writer.save(4L, bytes("v" + version));
        }
        writer.rebuild();

        assertEquals(List.of("000001.pack", "000005.pack"), names(root).stream()
                .filter(name -> name.endsWith(".pack")).toList());
        assertEquals("v10", text(reader.readAsStream(4L)));
    }

    private void saveVersions(String... versions) throws StorageException {
        for (String version : versions) {
            writer.save(1L, bytes(version));
        }
    }

    @Test
    void initStartsOverIfAListedSegmentDisappears() throws Exception {
        saveVersions("first", "second", "third");
        afterList = writer::rebuild;

        reader.init();

        assertFalse(Files.exists(first));
        assertTrue(listings > 1);
        assertEquals("third", text(reader.readAsStream(1L)));
    }

    /**
     * The writer replaces the only segment by a new one after each of the first listings.
     */
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void theReaderListsAgainAsOftenAsSegmentsDisappear(boolean opened) throws Exception {
        saveVersions("v0", "v0", "v0");
        reader.disk = new PackDisk() {
            // A reader that is open already has read the first segment.
            int calls = opened ? -1 : 0;

            @Override
            List<Path> list(Path root) throws IOException {
                List<Path> files = super.list(root);
                if (calls++ >= 0 && calls <= 6) {
                    assertDoesNotThrow(() -> {
                        saveVersions("v" + calls, "v" + calls);
                        writer.rebuild();
                    });
                    assertFalse(names(root).contains(files.get(0).getFileName().toString()));
                }
                return files;
            }
        };
        reader.init();

        assertEquals("v6", text(reader.readAsStream(1L)));
    }

    @Test
    void whatWindowsRefusesForAMomentIsLookedForAgain() throws Exception {
        writer.save(1L, bytes("one"));
        writer.save(2L, bytes("two"));
        reader.disk = new PackDisk() {
            int lists;
            int opens;

            @Override
            List<Path> list(Path root) throws IOException {
                if (++lists % 2 == 0) {
                    throw new AccessDeniedException("a segment that is being deleted");
                }
                return super.list(root);
            }

            @Override
            FileChannel open(Path file) throws IOException {
                if (++opens < 4) {
                    throw new AccessDeniedException(file.toString());
                }
                return super.open(file);
            }
        };
        reader.init();

        assertEquals("one", text(reader.readAsStream(1L)));
        assertTrue(reader.isExists(2L));
    }

    @Test
    void whatStaysRefusedIsAReadFailure() throws Exception {
        writer.save(1L, bytes("one"));
        AccessDeniedException refusal = new AccessDeniedException("no rights");
        reader.disk = new PackDisk() {
            int lists;

            @Override
            List<Path> list(Path root) throws IOException {
                if (++lists > 1) {
                    throw refusal;
                }
                return super.list(root);
            }
        };
        reader.init();

        assertSame(refusal, assertThrows(StorageException.class, () -> reader.isExists(1L)).getCause());
    }

    @Test
    void aSegmentDisappearsWhileTheIndexIsRebuilt() throws Exception {
        saveVersions("first", "second", "third");
        reader.init();
        writer.rebuild();
        assertFalse(Files.exists(first));
        saveVersions("fourth", "fifth");
        afterList = writer::rebuild;

        assertEquals("fifth", text(reader.readAsStream(1L)));
        assertFalse(Files.exists(root.resolve("000002.pack")));
    }

    @Test
    void aCommitLosesItsOlderSegmentDuringTheScan() throws Exception {
        saveVersions("first", "second");
        StagedSave staged = writer.stage(1L, bytes("third"));
        writer.save(2L, bytes("two"));
        reader.init();

        // The next record in segment 2 points into segment 1. The writer removes segment 1 after the
        // listing but before the reader checks the size of the staged file.
        staged.commit();
        afterList = writer::rebuild;
        assertEquals(5L, reader.size(1L));
        assertFalse(Files.exists(first));
        assertEquals("third", text(reader.readAsStream(1L)));
    }

    /**
     * The commit is read when its content is gone and the copy is in a segment that was not listed yet.
     */
    @Test
    void aCommittedFileMovesToASegmentThatTheReaderHasNotSeen() throws Exception {
        writer.save(1L, bytes("old"));
        writer.save(2L, bytes("two"));
        StagedSave staged = writer.stage(1L, bytes("third"));
        writer.save(2L, bytes("new"));
        reader.init();
        staged.commit();
        writer.save(3L, bytes("three"));
        writer.save(4L, bytes("four"));
        afterList = writer::rebuild;

        assertEquals(5L, reader.size(1L));
        assertFalse(Files.exists(first));
        assertTrue(Files.exists(root.resolve("000003.pack")));
        assertEquals("third", text(reader.readAsStream(1L)));
    }

    @Test
    void aFileMovesBetweenTheLookupAndTheRead() throws Exception {
        saveVersions("first", "second");
        StagedSave staged = writer.stage(1L, bytes("third"));
        reader.init();
        // The commit stays in segment 2 while the file moves there from segment 1.
        staged.commit();
        writer.save(2L, bytes("two"));
        assertEquals(5L, reader.size(1L));
        beforeOpen = writer::rebuild;

        assertEquals("third", text(reader.readAsStream(1L)));
        assertFalse(Files.exists(first));
    }

    /**
     * The writer copies the file to a new segment each time the reader is about to open the one it knows.
     */
    @Test
    void aFileMovesAgainAndAgainBetweenTheLookupAndTheRead() throws Exception {
        saveVersions("v0", "v0", "v0");
        reader.disk = new PackDisk() {
            int opens;

            @Override
            FileChannel open(Path file) throws IOException {
                if (++opens <= 3) {
                    assertDoesNotThrow(() -> {
                        saveVersions("v" + opens, "v" + opens);
                        writer.rebuild();
                    });
                    assertFalse(Files.exists(file));
                }
                return super.open(file);
            }
        };
        reader.init();

        assertEquals("v3", text(reader.readAsStream(1L)));
    }

    @ParameterizedTest
    @ValueSource(ints = {1, 2})
    void theSameMissingSegmentIsAnErrorEvenIfTheDirectoryGrows(int stale) throws Exception {
        // A directory cache lists one of the removed segments on each call.
        for (int i = 0; i <= stale; i++) {
            saveVersions("one", "two", "three");
        }
        writer.rebuild();
        reader.disk = new PackDisk() {
            @Override
            List<Path> list(Path root) throws IOException {
                assertTrue(listings <= stale, "the reader must give up");
                assertDoesNotThrow(() -> saveVersions("four", "five", "six"));
                List<Path> files = super.list(root);
                files.add(root.resolve("00000" + (1 + listings++ % stale) + ".pack"));
                return files;
            }
        };
        StorageException failure = assertThrows(StorageException.class, reader::init);
        assertEquals(NoSuchFileException.class, failure.getCause().getClass());
        assertEquals(stale + 1, listings);
    }

    /**
     * A directory on another machine may be listed from a cache.
     */
    @Test
    void aSegmentThatIsGoneButStillListedIsAReadFailure() throws Exception {
        for (long id = 1; id <= 4; id++) {
            writer.save(id, bytes("one"));
        }
        List<Path> cached = PackSegment.files(root);
        reader.disk = new PackDisk() {
            @Override
            List<Path> list(Path root) {
                assertTrue(++listings <= 3, "the reader must give up");
                return cached;
            }
        };
        reader.init();
        Files.delete(first);

        StorageException failure = assertThrows(StorageException.class, () -> reader.readAsStream(1L));
        assertEquals(NoSuchFileException.class, failure.getCause().getClass());
        assertEquals(1L, failure.getFileId());
    }

    private int saveAboutToFail() throws Exception {
        writer.save(1L, bytes("old"));
        int offset = (int) Files.size(first);
        writer.save(1L, bytes("new"));
        reader.init();
        assertEquals("new", text(reader.readAsStream(1L)));
        return offset;
    }

    @Test
    void aSaveIsWithdrawnBetweenTheLookupAndTheRead() throws Exception {
        int offset = saveAboutToFail();
        beforeOpen = () -> {
            try (RandomAccessFile file = new RandomAccessFile(first.toFile(), "rw")) {
                file.setLength(offset);
            }
        };

        assertEquals("old", text(reader.readAsStream(1L)));
    }

    @Test
    void aStagedFileTakesThePlaceOfTheWithdrawnSave() throws Exception {
        int offset = saveAboutToFail();
        beforeOpen = () -> {
            byte[] content = bytes("bad").readAllBytes();
            PackEntry staged = PackEntry.content(PackEntry.Kind.STAGED, 1L, offset, content);
            overwrite(first, offset, staged.encode(PackSegment.open(first).salt(), content));
        };

        assertEquals("old", text(reader.readAsStream(1L)));
    }
}
