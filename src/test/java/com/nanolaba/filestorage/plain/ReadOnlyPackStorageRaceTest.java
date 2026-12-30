package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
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
    void onlyAPreviousSegmentCanBeReadPastADamagedEntry() throws Exception {
        writer.save(1L, bytes("one"));
        reader.init();
        long offset = Files.size(first);
        writer.save(2L, bytes("two"));
        writer.save(3L, bytes("three"));
        PackRoots.damage(first, offset);
        assertFalse(reader.isExists(3L));

        writer.save(4L, bytes("four"));
        Files.delete(root.resolve("000001.idx"));
        assertTrue(reader.isExists(3L));
        assertEquals("four", text(reader.readAsStream(4L)));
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
