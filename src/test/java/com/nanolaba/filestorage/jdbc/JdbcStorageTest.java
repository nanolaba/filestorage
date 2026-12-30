package com.nanolaba.filestorage.jdbc;

import com.nanolaba.filestorage.AbstractStorageTest;
import com.nanolaba.filestorage.FileTail;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;
import com.nanolaba.filestorage.gzip.GzipProxyStorage;
import com.nanolaba.filestorage.memory.MemoryStorage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.List;
import java.util.stream.Stream;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.compressibleText;
import static com.nanolaba.filestorage.TestStreams.text;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The contract of a {@link JdbcStorage} and its rows; the transactions, the settings and the statistics have tests of
 * their own.
 */
public class JdbcStorageTest extends AbstractStorageTest<JdbcStorage> {

    private static final int LIMIT = 100_000;

    private TestDatabase database;
    private WatchedDataSource dataSource;

    @Override
    protected JdbcStorage createStorage(Path dir) throws Exception {
        database = new TestDatabase();
        database.createTable("stored_file");
        dataSource = new WatchedDataSource(database.dataSource());
        JdbcStorage storage = new JdbcStorage();
        storage.setDataSource(dataSource);
        storage.setMaxFileSize(LIMIT);
        storage.init();
        return storage;
    }

    @AfterEach
    void everyConnectionIsClosed() throws Exception {
        database.close();
        assertEquals(0, dataSource.open.get());
    }

    @Override
    protected long maxFileSize() {
        return LIMIT;
    }

    /**
     * There is no history: only the files that are there are counted.
     */
    @Override
    protected boolean tracksStatistics() {
        return false;
    }

    @Test
    void aFileIsARow() throws Exception {
        storage.save(7L, bytes("123"));

        assertEquals("1", database.query("select count(*) from stored_file"));
        assertEquals("3", database.query("select file_size from stored_file where id = 7"));
    }

    @Test
    void aSavedFileIsReplacedInItsRow() throws Exception {
        storage.save(7L, bytes("123"));
        storage.save(7L, bytes("12345"));

        assertEquals("1", database.query("select count(*) from stored_file"));
        assertEquals("5", database.query("select file_size from stored_file"));
    }

    @Test
    void aFileOfTheLargestSizeIsSaved() throws Exception {
        byte[] content = compressibleText(LIMIT, 1);

        storage.save(1L, new ByteArrayInputStream(content));
        assertArrayEquals(content, storage.readAsStream(1L).readAllBytes());

        storage.write(2L, out -> out.write(content));
        assertArrayEquals(content, storage.readAsStream(2L).readAllBytes());
    }

    @Test
    void aLargerFileIsRefusedAndThePreviousOneStays() throws Exception {
        storage.save(1L, bytes("123"));
        byte[] content = new byte[LIMIT + 1];

        for (Executable save : List.<Executable>of(
                () -> storage.save(1L, new ByteArrayInputStream(content)),
                () -> storage.stage(1L, new ByteArrayInputStream(content)),
                () -> storage.write(1L, out -> out.write(content)))) {
            StorageException e = assertThrows(StorageException.class, save);
            assertEquals("The content for id '1' is longer than 100000 bytes, the maxFileSize of this JdbcStorage",
                    e.getMessage());
            assertEquals(1L, e.getFileId());
        }

        assertEquals("123", text(storage.readAsStream(1L)));
    }

    /**
     * A stream that nobody closes must not take a connection of the pool with it.
     */
    @Test
    void anOpenStreamHoldsNoConnection() throws Exception {
        storage.save(1L, bytes("123"));

        try (InputStream in = storage.readAsStream(1L)) {
            assertEquals(0, dataSource.open.get());
            assertEquals("123", text(in));
        }
    }

    @Test
    void theIdActionMayUseTheStorage() throws Exception {
        for (long id = 1; id <= 5; id++) {
            storage.save(id, bytes("123"));
        }

        storage.forEachId(id -> {
            assertEquals(0, dataSource.open.get());
            storage.delete(id);
        });

        assertEquals("0", database.query("select count(*) from stored_file"));
    }

    @Test
    void theSizeIsFoundWithoutTheContent() throws Exception {
        storage.save(1L, bytes("123"));
        database.execute("update stored_file set file_size = 77");

        assertEquals(77L, storage.size(1L));
        assertTrue(storage.isExists(1L));
    }

    @Test
    void aContentOfAnotherSizeIsDamaged() throws Exception {
        storage.save(1L, bytes("123"));
        database.execute("update stored_file set file_size = 4");

        assertDamaged(1L);

        storage.save(1L, bytes("456"));
        assertEquals("456", text(storage.readAsStream(1L)));
    }

    @Test
    void aMissingContentIsDamaged() throws Exception {
        storage.save(1L, bytes(""));
        database.execute(TestDatabase.isPostgres() ? "alter table stored_file alter column content drop not null"
                : "alter table stored_file alter column content set null");
        database.execute("update stored_file set content = null");

        assertDamaged(1L);
    }

    private void assertDamaged(long id) {
        for (Executable read : List.<Executable>of(
                () -> storage.readAsStream(id),
                () -> storage.read(id, new ByteArrayOutputStream()),
                () -> storage.readTail(id, 1))) {
            assertEquals(id, assertThrows(StorageFileDamagedException.class, read).getFileId());
        }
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

            @Override
            public void write(byte[] b, int off, int len) throws IOException {
                throw failure;
            }
        }));

        assertSame(failure, e.getCause());
        assertEquals("Can't read file for id '1'", e.getMessage());
        assertEquals(1L, e.getFileId());
    }

    @Test
    void aBrokenInputOrWriterIsNamed() {
        InputStream broken = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("cut off");
            }
        };

        for (Executable save : List.<Executable>of(
                () -> storage.save(1L, broken),
                () -> storage.write(1L, out -> {
                    throw new IOException("cut off");
                }))) {
            StorageException e = assertThrows(StorageException.class, save);
            assertEquals("Can't save file for id '1'", e.getMessage());
            assertEquals("cut off", e.getCause().getMessage());
            assertEquals(1L, e.getFileId());
        }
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
    }

    @Test
    void aFailedCommitCanBeTriedAgain() throws Exception {
        StagedSave staged = storage.stage(1L, bytes("123"));
        dataSource.hook = call -> {
            throw new SQLException("the connection is lost", "08006");
        };
        assertThrows(StorageException.class, staged::commit);
        dataSource.hook = call -> {
        };

        staged.commit();

        assertEquals("123", text(storage.readAsStream(1L)));
    }

    @Test
    void aFailureOfTheDatabaseIsNamed() throws Exception {
        storage.save(1L, bytes("123"));
        SQLException failure = new SQLException("the connection is lost", "08006");
        dataSource.hook = call -> {
            throw failure;
        };

        assertFailure("Can't save file for id '1'", 1L, failure, () -> storage.save(1L, bytes("456")));
        assertFailure("Can't read file for id '1'", 1L, failure, () -> storage.readAsStream(1L));
        assertFailure("Can't read file for id '1'", 1L, failure, () -> storage.readTail(1L, 1));
        assertFailure("Can't read the size of the file for id '1'", 1L, failure, () -> storage.size(1L));
        assertFailure("Can't read the size of the file for id '1'", 1L, failure, () -> storage.isExists(1L));
        assertFailure("Can't delete file for id '1'", 1L, failure, () -> storage.delete(1L));
        assertFailure("Can't list the files in the table stored_file", null, failure, () -> storage.forEachId(id -> {
        }));
        dataSource.hook = call -> {
        };
        assertEquals("123", text(storage.readAsStream(1L)));
    }

    private static void assertFailure(String message, Long id, SQLException cause, Executable action) {
        StorageException e = assertThrows(StorageException.class, action);
        assertEquals(message, e.getMessage());
        assertSame(cause, e.getCause());
        assertEquals(id, e.getFileId());
    }

    @Test
    void aNullIdIsRejectedByEveryMethod() {
        for (Executable call : Stream.<Executable>of(
                () -> storage.stage(null, bytes("1")),
                () -> storage.write(null, out -> out.write(1)),
                () -> storage.read(null, new ByteArrayOutputStream()),
                () -> storage.readAsStream(null),
                () -> storage.size(null),
                () -> storage.delete(null)).toList()) {
            assertEquals("id", assertThrows(NullPointerException.class, call).getMessage());
        }
        assertEquals(List.of("select"), dataSource.calls, "only init() asked the database");
    }

    @Test
    void itKeepsCompressedFilesAndFindsTheirSizes() throws Exception {
        GzipProxyStorage gzip = new GzipProxyStorage();
        gzip.setOriginalStorage(storage);
        byte[] content = compressibleText(50_000, 1);

        gzip.save(1L, new ByteArrayInputStream(content));

        assertTrue(storage.size(1L) < 25_000);
        assertEquals(50_000L, gzip.size(1L));
        assertArrayEquals(content, gzip.readAsStream(1L).readAllBytes());
    }

    /**
     * The sizes of files whose storage can't read their ends.
     */
    @Test
    void itKeepsTheSizesOfAGzipProxyStorage() throws Exception {
        GzipProxyStorage gzip = new GzipProxyStorage();
        gzip.setOriginalStorage(new MemoryStorage() {
            @Override
            public FileTail readTail(Long id, int maxBytes) {
                throw new UnsupportedOperationException();
            }
        });
        gzip.setFilesizeStorage(storage);

        gzip.save(1L, new ByteArrayInputStream(new byte[5000]));

        assertEquals("5000", text(storage.readAsStream(1L)));
        assertEquals(5000L, gzip.size(1L));
        gzip.delete(1L);
        assertFalse(storage.isExists(1L));
    }

    @Test
    void savesOfOneNewFileAtOnceLeaveOneOfThem() throws Exception {
        inParallel(200, i -> storage.save(i % 5, bytes("version " + i)));

        assertEquals("5", database.query("select count(*) from stored_file"));
        for (long id = 0; id < 5; id++) {
            assertInstanceOf(String.class, text(storage.readAsStream(id)));
        }
    }
}
