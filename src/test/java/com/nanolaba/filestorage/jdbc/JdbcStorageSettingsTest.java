package com.nanolaba.filestorage.jdbc;

import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.StorageException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import java.io.ByteArrayOutputStream;
import java.sql.SQLException;
import java.util.List;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The settings of a {@link JdbcStorage} and what {@link JdbcStorage#init()} makes of them.
 */
class JdbcStorageSettingsTest {

    private TestDatabase database;
    private JdbcStorage storage;

    @BeforeEach
    void createDatabase() throws Exception {
        database = new TestDatabase();
        storage = new JdbcStorage();
    }

    @AfterEach
    void closeDatabase() throws Exception {
        database.close();
    }

    @Test
    void theDefaults() {
        assertNull(storage.getDataSource());
        assertEquals("stored_file", storage.getTable());
        assertEquals(10 * 1024 * 1024, storage.getMaxFileSize());
        assertEquals(OpenTransaction.REFUSE, storage.getOpenTransaction());
    }

    @Test
    void theSettingsAreGivenBack() {
        storage.setDataSource(database.dataSource());
        storage.setTable("app.scan");
        storage.setMaxFileSize(5);
        storage.setOpenTransaction(OpenTransaction.JOIN);

        assertSame(database.dataSource(), storage.getDataSource());
        assertEquals("app.scan", storage.getTable());
        assertEquals(5, storage.getMaxFileSize());
        assertEquals(OpenTransaction.JOIN, storage.getOpenTransaction());
    }

    /**
     * The name goes into the statements as it is, so it must not be able to be more than a name.
     */
    @Test
    void theTableMustBeAPlainName() {
        for (String name : List.of("scan", "_scan$1", "app.scan", "db.app.Scan_2")) {
            storage.setTable(name);
            assertEquals(name, storage.getTable());
        }
        for (String name : List.of("", " ", "1scan", "a b", "a;drop table b", "a--", "\"a\"", "a.", ".a", "a..b",
                "a.b.c.d", "a\n", "таблица")) {
            assertEquals("The table must be a name of letters, digits, _ and $, with a schema before a dot if it "
                            + "needs one: " + name,
                    assertThrows(IllegalArgumentException.class, () -> storage.setTable(name)).getMessage());
        }
        assertThrows(NullPointerException.class, () -> storage.setTable(null));
        assertEquals("db.app.Scan_2", storage.getTable());
    }

    @Test
    void theLargestFileHasOneByteToOneGigabyte() {
        for (int size : new int[]{1, 1024 * 1024 * 1024}) {
            storage.setMaxFileSize(size);
            assertEquals(size, storage.getMaxFileSize());
        }
        for (int size : new int[]{Integer.MIN_VALUE, 0, 1024 * 1024 * 1024 + 1}) {
            assertEquals("The largest file must have 1 to 1073741824 bytes: " + size,
                    assertThrows(IllegalArgumentException.class, () -> storage.setMaxFileSize(size)).getMessage());
        }
    }

    @Test
    void whatToDoWithAnOpenTransactionMustBeSaid() {
        assertEquals("openTransaction",
                assertThrows(NullPointerException.class, () -> storage.setOpenTransaction(null)).getMessage());
    }

    @Test
    void withoutADataSourceItDoesNotStart() {
        assertEquals("The DataSource of the JdbcStorage is not set",
                assertThrows(IllegalStateException.class, storage::init).getMessage());
    }

    @Test
    void aMissingTableIsNotCreated() {
        storage.setDataSource(database.dataSource());

        StorageException e = assertThrows(StorageException.class, storage::init);

        assertEquals("Can't use the table stored_file: it needs the columns id, file_size, saved and content",
                e.getMessage());
        assertInstanceOf(SQLException.class, e.getCause());
        assertNull(e.getFileId());
        assertThrows(SQLException.class, () -> database.query("select count(*) from stored_file"));
        assertThrows(IllegalStateException.class, () -> storage.size(1L));
    }

    @Test
    void aTableWithoutAColumnIsRefused() throws Exception {
        storage.setDataSource(database.dataSource());
        for (String column : List.of("file_size", "saved", "content")) {
            database.createTable("stored_file");
            database.execute("alter table stored_file drop column " + column);

            assertThrows(StorageException.class, storage::init, column);

            database.execute("drop table stored_file");
        }
    }

    @Test
    void theStartChangesNothing() throws Exception {
        database.createTable("stored_file");
        WatchedDataSource watched = new WatchedDataSource(database.dataSource());
        storage.setDataSource(watched);

        storage.init();

        assertEquals(List.of("select"), watched.calls);
        assertEquals(0, watched.open.get());
    }

    @Test
    void beforeInitNothingWorks() {
        storage.setDataSource(database.dataSource());
        for (Executable call : List.<Executable>of(
                () -> storage.save(1L, bytes("1")),
                () -> storage.stage(1L, bytes("1")),
                () -> storage.write(1L, out -> out.write(1)),
                () -> storage.read(1L, new ByteArrayOutputStream()),
                () -> storage.readAsStream(1L),
                () -> storage.readTail(1L, 1),
                () -> storage.size(1L),
                () -> storage.isExists(1L),
                () -> storage.delete(1L),
                () -> storage.forEachId(id -> {
                }),
                () -> storage.getStorageInfo())) {
            assertEquals("JdbcStorage.init() was not called",
                    assertThrows(IllegalStateException.class, call).getMessage());
        }
    }

    @Test
    void settingsChangedLaterWaitForTheNextInit() throws Exception {
        database.createTable("stored_file");
        database.createTable("scan");
        storage.setDataSource(database.dataSource());
        storage.init();

        storage.setTable("scan");
        storage.setMaxFileSize(1);
        storage.setDataSource(null);
        storage.save(1L, bytes("123"));

        assertEquals("1", database.query("select count(*) from stored_file"));
        assertEquals("0", database.query("select count(*) from scan"));
    }

    @Test
    void theTableMayBeInASchema() throws Exception {
        String schema = "files_" + Long.toHexString(System.nanoTime());
        database.execute("create schema " + schema);
        try {
            database.createTable(schema + ".scan");
            storage.setDataSource(database.dataSource());
            storage.setTable(schema + ".scan");
            storage.init();

            storage.save(1L, bytes("123"));

            assertEquals("123", text(storage.readAsStream(1L)));
            IStorageInfo info = storage.getStorageInfo();
            assertEquals(1L, info.getFileCount());
            storage.forEachId(storage::delete);
            assertEquals("0", database.query("select count(*) from " + schema + ".scan"));
        } finally {
            database.execute("drop schema " + schema + " cascade");
        }
    }
}
