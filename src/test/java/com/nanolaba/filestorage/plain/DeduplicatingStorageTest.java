package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.FileTail;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.TestStreams.BrokenInputStream;
import com.nanolaba.filestorage.memory.MemoryStorage;
import com.nanolaba.filestorage.util.Sha256;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.stream.Stream;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The contract of a {@link DeduplicatingStorage} and how it keeps the contents; its settings, the sweep and what it
 * forces to the disk have tests of their own.
 */
class DeduplicatingStorageTest extends AbstractStorageTest<DeduplicatingStorage> {

    static final Instant NOW = Instant.parse("2026-05-17T12:00:00Z");
    static final Instant LONG_AGO = Instant.parse("2020-01-01T00:00:00Z");

    @Override
    protected DeduplicatingStorage createStorage(Path dir) throws Exception {
        return opened(dir);
    }

    @Override
    protected boolean tracksStatistics() {
        return false;
    }

    static DeduplicatingStorage opened(Path root) throws Exception {
        DeduplicatingStorage storage = new DeduplicatingStorage();
        storage.setRootDirectory(root.toString());
        storage.setSyncOnSave(false);
        storage.clock = Clock.fixed(NOW, ZoneOffset.UTC);
        storage.init();
        return storage;
    }

    /**
     * Where the storage keeps this content.
     */
    static Path contentFile(Path root, String content) {
        String hash = Sha256.hex(content.getBytes(StandardCharsets.UTF_8));
        return root.resolve("contents").resolve(hash.substring(0, 2)).resolve(hash.substring(2, 4))
                .resolve(hash + ".dt");
    }

    /**
     * All files in the directory of the contents, temporary ones too.
     */
    static List<Path> contents(Path root) throws IOException {
        try (Stream<Path> files = Files.walk(root.resolve("contents"))) {
            return files.filter(Files::isRegularFile).sorted().toList();
        }
    }

    private static List<Path> contentFiles(Path root, String... contents) {
        return Stream.of(contents).map(content -> contentFile(root, content)).sorted().toList();
    }

    static Instant modified(Path file) throws IOException {
        return Files.getLastModifiedTime(file).toInstant();
    }

    @Test
    void equalFilesAreStoredOnceUnderTheirHash() throws Exception {
        storage.save(1L, bytes("123"));
        storage.save(2L, bytes("123"));
        storage.write(3L, out -> out.write("123".getBytes(StandardCharsets.UTF_8)));
        storage.save(4L, bytes("other"));

        Path file = tempDir.resolve("contents/a6/65/a665a45920422f9d417e4867efdc4fb8a04a1f3fff1fa07e998e86f7f7a27ae3.dt");
        assertEquals(file, contentFile(tempDir, "123"));
        assertEquals("123", Files.readString(file));
        assertEquals(contentFiles(tempDir, "123", "other"), contents(tempDir));
        for (long id = 1; id <= 3; id++) {
            assertEquals("123", text(storage.readAsStream(id)));
            assertEquals(3L, storage.size(id));
        }
        assertEquals("other", text(storage.readAsStream(4L)));
    }

    /**
     * Without the storage the files can be found again from the references, which are text.
     */
    @Test
    void aReferenceIsTheHashAndTheSize() throws Exception {
        storage.save(1L, bytes("123"));

        RecordStorage references = new RecordStorage();
        references.setRootDirectory(tempDir.resolve("references").toString());
        references.setRecordSize(128);
        references.init();
        assertEquals("a665a45920422f9d417e4867efdc4fb8a04a1f3fff1fa07e998e86f7f7a27ae3 3",
                text(references.readAsStream(1L)));
    }

    @Test
    void aFileIsReplacedOrDeletedWithoutItsCopies() throws Exception {
        storage.save(1L, bytes("shared"));
        storage.save(2L, bytes("shared"));
        storage.save(3L, bytes("shared"));

        storage.save(1L, bytes("new"));
        storage.delete(2L);

        assertEquals("new", text(storage.readAsStream(1L)));
        assertFalse(storage.isExists(2L));
        assertEquals("shared", text(storage.readAsStream(3L)));
        assertEquals(contentFiles(tempDir, "shared", "new"), contents(tempDir), "the contents are left to the sweep");
    }

    /**
     * No file is ever changed in place, so a reader neither sees a new version nor, on Windows, keeps it out.
     */
    @Test
    void aFileIsReplacedWhileItIsRead() throws Exception {
        storage.save(1L, bytes("version 1"));

        try (InputStream in = storage.readAsStream(1L)) {
            storage.save(1L, bytes("version 2"));
            assertEquals("version 1", text(in));
        }

        assertEquals("version 2", text(storage.readAsStream(1L)));
    }

    /**
     * The sweep spares a content that was saved again lately.
     */
    @Test
    void aSaveOfAStoredContentRenewsItsTime() throws Exception {
        storage.save(1L, bytes("123"));
        Files.setLastModifiedTime(contentFile(tempDir, "123"), FileTime.from(LONG_AGO));

        storage.save(2L, bytes("123"));

        assertEquals(NOW, modified(contentFile(tempDir, "123")));
    }

    /**
     * A copy can repair a file that a power loss cut off.
     */
    @Test
    void aStoredContentOfAnotherSizeIsReplaced() throws Exception {
        storage.save(1L, bytes("123"));
        Files.writeString(contentFile(tempDir, "123"), "1");

        storage.save(2L, bytes("123"));

        assertEquals("123", text(storage.readAsStream(1L)));
        assertEquals(contentFiles(tempDir, "123"), contents(tempDir));
    }

    /**
     * The time of a file that another user owns can't be set, as after a backup was restored; the sweep would take the
     * content for an old one.
     */
    @Test
    void aStoredContentWhoseTimeCantBeSetIsReplaced() throws Exception {
        storage.save(1L, bytes("123"));
        Path file = contentFile(tempDir, "123");
        Files.setLastModifiedTime(file, FileTime.from(LONG_AGO));
        DeduplicatingStorage again = new DeduplicatingStorage() {
            @Override
            void renew(Path renewed) throws IOException {
                if (renewed.equals(file)) {
                    throw new IOException("not the owner");
                }
                super.renew(renewed);
            }
        };
        again.setRootDirectory(tempDir.toString());
        again.clock = storage.clock;
        again.init();

        again.save(2L, bytes("123"));

        assertEquals(NOW, modified(file));
        assertEquals("123", text(again.readAsStream(1L)));
        assertEquals(contentFiles(tempDir, "123"), contents(tempDir));
    }

    private static void assertDamaged(Executable read) {
        StorageException e = assertThrows(StorageFileDamagedException.class, read);
        assertEquals(1L, e.getFileId());
        assertEquals("The file for id '1' is damaged", e.getMessage());
    }

    /**
     * Not a missing file: the storage knows that there was one.
     */
    @Test
    void aMissingContentIsDamage() throws Exception {
        storage.save(1L, bytes("123"));
        Files.delete(contentFile(tempDir, "123"));

        assertDamaged(() -> storage.readAsStream(1L));
        assertDamaged(() -> storage.read(1L, OutputStream.nullOutputStream()));
        assertDamaged(() -> storage.readTail(1L, 1));
        assertTrue(storage.isExists(1L));
    }

    @Test
    void aContentOfTheWrongSizeIsDamage() throws Exception {
        storage.save(1L, bytes("123"));
        Files.writeString(contentFile(tempDir, "123"), "12");

        assertDamaged(() -> storage.readAsStream(1L));
        assertDamaged(() -> storage.readTail(1L, 1));
    }

    @Test
    void aReferenceThatIsNoneIsDamage() throws Exception {
        MemoryStorage references = new MemoryStorage();
        storage = withReferences(references);
        String hash = Sha256.hex("123".getBytes(StandardCharsets.UTF_8));

        for (String reference : List.of("", "123", hash, hash + " ", hash + " -3", hash + " 3 ",
                hash.toUpperCase() + " 3", hash.substring(1) + " 3", "../" + hash.substring(3) + " 3",
                hash + " 99999999999999999999", hash + " 9999999999999999999")) {
            references.save(1L, bytes(reference));

            assertDamaged(() -> storage.readAsStream(1L));
            assertDamaged(() -> storage.readTail(1L, 1));
            assertDamaged(() -> storage.size(1L));
        }
    }

    private DeduplicatingStorage withReferences(MemoryStorage references) throws Exception {
        DeduplicatingStorage own = new DeduplicatingStorage();
        own.setRootDirectory(tempDir.resolve("own").toString());
        own.setReferences(references);
        own.setSyncOnSave(false);
        own.init();
        return own;
    }

    @Test
    void aReferenceThatCantBeReadIsNoDamage() throws Exception {
        MemoryStorage references = new MemoryStorage() {
            @Override
            public InputStream readAsStream(Long id) {
                return new BrokenInputStream(5);
            }
        };
        storage = withReferences(references);
        storage.save(1L, bytes("123"));

        StorageException e = assertThrows(StorageException.class, () -> storage.readAsStream(1L));

        assertSame(StorageException.class, e.getClass());
        assertEquals("Can't read file for id '1'", e.getMessage());
        assertEquals(1L, e.getFileId());
        assertEquals(IOException.class, e.getCause().getClass());
    }

    /**
     * Between the reference and the content the file can be replaced and its content swept.
     */
    @Test
    void aFileReplacedWhileItIsOpenedIsReadInItsNewVersion() throws Exception {
        Deque<String> given = new ArrayDeque<>();
        MemoryStorage references = new MemoryStorage() {
            @Override
            public InputStream readAsStream(Long id) throws StorageException {
                return given.isEmpty() ? super.readAsStream(id) : bytes(given.poll());
            }
        };
        storage = withReferences(references);
        storage.save(1L, bytes("new"));
        String swept = Sha256.hex(new byte[1]) + " 1";
        String sweptToo = Sha256.hex(new byte[2]) + " 2";

        given.addAll(List.of(swept, sweptToo));
        assertEquals("new", text(storage.readAsStream(1L)));

        given.addAll(List.of(swept, sweptToo));
        assertEquals("ew", new String(storage.readTail(1L, 2).bytes(), StandardCharsets.UTF_8));

        given.addAll(List.of(swept));
        assertEquals(3L, storage.readTail(1L, 2).fileSize());
    }

    @Test
    void aStagedFileIsNotStoredBeforeItsCommit() throws Exception {
        storage.save(1L, bytes("version 1"));

        try (StagedSave staged = storage.stage(1L, bytes("version 2"))) {
            assertEquals(9L, staged.getResult().getBytesSaved());
            assertEquals("version 1", text(storage.readAsStream(1L)));
            assertFalse(Files.exists(contentFile(tempDir, "version 2")));
            assertEquals(2, contents(tempDir).size());

            staged.commit();
            assertEquals("version 2", text(storage.readAsStream(1L)));
            assertEquals(NOW, modified(contentFile(tempDir, "version 2")), "the time of the commit, not of the stage");
            assertEquals("The file for id '1' is committed already",
                    assertThrows(IllegalStateException.class, staged::commit).getMessage());
        }

        assertEquals("version 2", text(storage.readAsStream(1L)));
        assertEquals(contentFiles(tempDir, "version 1", "version 2"), contents(tempDir));
    }

    @Test
    void aDiscardedFileLeavesNothing() throws Exception {
        storage.save(1L, bytes("version 1"));

        StagedSave staged = storage.stage(1L, bytes("version 2"));
        staged.discard();
        staged.discard();

        assertEquals("version 1", text(storage.readAsStream(1L)));
        assertEquals(contentFiles(tempDir, "version 1"), contents(tempDir));
        assertEquals("The file for id '1' is discarded already",
                assertThrows(IllegalStateException.class, staged::commit).getMessage());
    }

    /**
     * The content was there when the file was staged and is swept before the commit: nobody referred to it.
     */
    @Test
    void aStagedFileKeepsItsOwnContent() throws Exception {
        storage.save(1L, bytes("123"));
        storage.save(2L, bytes("other"));
        storage.delete(1L);
        Files.setLastModifiedTime(contentFile(tempDir, "123"), FileTime.from(LONG_AGO));

        StagedSave staged = storage.stage(3L, bytes("123"));
        storage.rebuild();
        assertFalse(Files.exists(contentFile(tempDir, "123")));
        staged.commit();

        assertEquals("123", text(storage.readAsStream(3L)));
    }

    /**
     * The storage of the references fails once: the content is stored by then, and the commit can be tried again.
     */
    @Test
    void aFailureToKeepTheReferenceLeavesThePreviousVersion() throws Exception {
        StorageException failure = new StorageException("no references today", 1L);
        boolean[] failing = new boolean[1];
        MemoryStorage references = new MemoryStorage() {
            @Override
            public com.nanolaba.filestorage.SaveResult save(Long id, InputStream in) throws StorageException {
                if (failing[0]) {
                    throw failure;
                }
                return super.save(id, in);
            }
        };
        storage = withReferences(references);
        storage.save(1L, bytes("version 1"));
        failing[0] = true;

        assertSame(failure, assertThrows(StorageException.class, () -> storage.save(1L, bytes("version 2"))));
        StagedSave staged = storage.stage(1L, bytes("version 3"));
        assertSame(failure, assertThrows(StorageException.class, staged::commit));
        assertEquals("version 1", text(storage.readAsStream(1L)));

        failing[0] = false;
        staged.commit();
        assertEquals("version 3", text(storage.readAsStream(1L)));
        assertTrue(contents(tempDir.resolve("own")).stream().noneMatch(file -> file.toString().endsWith(".tmp")));
    }

    @Test
    void aFailedSaveLeavesNoTemporaryFile() throws Exception {
        assertThrows(StorageException.class, () -> storage.save(1L, new BrokenInputStream(100_000)));
        assertThrows(StorageException.class, () -> storage.write(1L, out -> {
            out.write(1);
            throw new IOException("the generator failed");
        }));
        assertThrows(IllegalStateException.class, () -> storage.write(1L, out -> {
            throw new IllegalStateException("the generator failed");
        }));
        InputStream unclosable = new FilterInputStream(bytes("123")) {
            @Override
            public void close() throws IOException {
                throw new IOException("can't close");
            }
        };
        StorageException e = assertThrows(StorageException.class, () -> storage.save(1L, unclosable));

        assertEquals("Can't save file for id '1'", e.getMessage());
        assertEquals("can't close", e.getCause().getMessage());
        assertEquals(1L, e.getFileId());
        assertFalse(storage.isExists(1L));
        assertEquals(List.of(), contents(tempDir));
    }

    @Test
    void aContentThatCantBeStoredFailsTheSave() throws Exception {
        Files.writeString(tempDir.resolve("contents/a6"), "a file in the place of a directory");

        StorageException e = assertThrows(StorageException.class, () -> storage.save(1L, bytes("123")));

        assertEquals("Can't save file for id '1'", e.getMessage());
        assertEquals(1L, e.getFileId());
        assertFalse(storage.isExists(1L));
        assertEquals(1, contents(tempDir).size());
        assertDoesNotReadAsMissing();
    }

    private void assertDoesNotReadAsMissing() {
        assertThrows(StorageFileNotFoundException.class, () -> storage.read(1L, new ByteArrayOutputStream()));
    }

    @Test
    void aFailureToReadAContentIsNoDamage() throws Exception {
        storage.save(1L, bytes("123"));

        IOException failure = new IOException("the client is gone");
        StorageException e = assertThrows(StorageException.class, () -> storage.read(1L, new OutputStream() {
            @Override
            public void write(int b) throws IOException {
                throw failure;
            }
        }));

        assertSame(StorageException.class, e.getClass());
        assertEquals("Can't read file for id '1'", e.getMessage());
        assertEquals(1L, e.getFileId());
        assertSame(failure, e.getCause());
    }

    @Test
    void theIdsAreThoseOfTheReferences() throws Exception {
        storage.save(-7L, bytes("123"));
        storage.save(1_000_000L, bytes("123"));
        storage.save(5L, bytes("5"));
        storage.delete(5L);

        List<Long> ids = new ArrayList<>();
        storage.forEachId(ids::add);
        ids.sort(null);

        assertEquals(List.of(-7L, 1_000_000L), ids);
    }

    @Test
    void theEndOfALargeFileIsReadAlone() throws Exception {
        storage.save(1L, bytes("0123456789"));

        FileTail tail = storage.readTail(1L, 3);

        assertEquals(10L, tail.fileSize());
        assertEquals("789", new String(tail.bytes(), StandardCharsets.UTF_8));
    }

    @Test
    void theStatisticsTellWhatIsSaved() throws Exception {
        storage.save(1L, bytes("12345"));
        storage.save(2L, bytes("12345"));
        storage.save(3L, bytes("12345"));
        storage.save(4L, bytes("abc"));
        storage.delete(4L);

        DeduplicatingStorageInfo info = storage.getStorageInfo();

        assertEquals(3L, info.getFileCount());
        assertEquals(15L, info.getReferencedSize());
        assertEquals(2L, info.getContentCount(), "with the one that waits for the sweep");
        assertEquals(8L, info.getTotalSize());
        assertNull(info.getLastRebuild());
        assertEquals(ZoneId.systemDefault(), info.getZone());
        Path properties = tempDir.resolve(StorageLayout.FILENAME);
        assertEquals(modified(properties), info.getCreated());

        Files.setLastModifiedTime(properties, FileTime.from(Instant.now().minus(1, ChronoUnit.DAYS)));
        var days = info.getDays(LocalDate.MIN, LocalDate.MAX);
        assertEquals(2, days.size());
        for (var day : days) {
            assertEquals(3L, day.files());
            assertEquals(8L, day.bytes());
            assertFalse(day.exact());
        }
    }

    /**
     * A temporary file and what doesn't belong into the storage are no contents, and a damaged reference has no size.
     */
    @Test
    void theStatisticsSkipWhatTheyCantCount() throws Exception {
        MemoryStorage references = new MemoryStorage() {
            @Override
            public InputStream readAsStream(Long id) throws StorageException {
                if (id == 3L) {
                    throw new StorageFileNotFoundException(id); // deleted since it was listed
                }
                return super.readAsStream(id);
            }
        };
        storage = withReferences(references);
        storage.save(1L, bytes("12345"));
        references.save(2L, bytes("damaged"));
        references.save(3L, bytes("deleted"));
        Path root = tempDir.resolve("own");
        Files.copy(contentFile(root, "12345"), root.resolve("contents").resolve(contentFile(root, "12345").getFileName()));
        Files.writeString(root.resolve("contents/notes.txt"), "not ours");

        try (StagedSave ignored = storage.stage(4L, bytes("staged"))) {
            DeduplicatingStorageInfo info = storage.getStorageInfo();
            assertEquals(3L, info.getFileCount());
            assertEquals(5L, info.getReferencedSize());
            assertEquals(1L, info.getContentCount());
            assertEquals(5L, info.getTotalSize());
        }
    }

    /**
     * The sweep may delete a file while the statistics are counted.
     */
    @Test
    void aFileThatVanishesDuringTheWalkIsSkipped() throws Exception {
        Path directory = tempDir.resolve("contents");
        ContentFiles.Visitor visitor = new ContentFiles(directory).new Visitor((sha256, file, size) -> { });

        assertEquals(FileVisitResult.CONTINUE, visitor.visitFileFailed(directory.resolve("a6"),
                new NoSuchFileException("a6")));
        IOException failure = new IOException("disk failure");
        assertSame(failure, assertThrows(IOException.class,
                () -> visitor.visitFileFailed(directory.resolve("a6"), failure)));
        NoSuchFileException missing = new NoSuchFileException("contents");
        assertSame(missing, assertThrows(IOException.class, () -> visitor.visitFileFailed(directory, missing)));
    }

    @Test
    void statisticsThatCantBeReadFail() throws Exception {
        MemoryStorage references = new MemoryStorage() {
            @Override
            public InputStream readAsStream(Long id) {
                return new BrokenInputStream(5);
            }
        };
        storage = withReferences(references);
        storage.save(1L, bytes("12345"));
        Path root = tempDir.resolve("own");
        DeduplicatingStorageInfo info = storage.getStorageInfo();
        assertEquals("Can't read file for id '1'",
                assertThrows(StorageException.class, info::getReferencedSize).getMessage());
        Files.delete(root.resolve(StorageLayout.FILENAME));
        Files.move(root.resolve("contents"), root.resolve("moved"));

        assertEquals("Can't read when the storage in " + root + " was created",
                assertThrows(StorageException.class, info::getCreated).getMessage());
        assertEquals("Can't list the contents of the storage in " + root,
                assertThrows(StorageException.class, info::getTotalSize).getMessage());
        assertEquals("Can't list the contents of the storage in " + root,
                assertThrows(StorageException.class, info::getContentCount).getMessage());
    }
}
