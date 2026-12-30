package com.nanolaba.filestorage.jdbc;

import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.support.TransactionTemplate;

import java.io.ByteArrayOutputStream;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static com.nanolaba.filestorage.TestStreams.text;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Whose transaction a {@link JdbcStorage} works in, and what it does when another one saves the same file first.
 */
class JdbcStorageTransactionTest {

    private static final String REFUSAL = "The DataSource of this JdbcStorage gave a connection with autocommit off: "
            + "it is in a transaction of the application, or the pool gives all its connections so. Say which with "
            + "setOpenTransaction: JOIN for the first, COMMIT for the second";

    private TestDatabase database;
    private WatchedDataSource dataSource;
    private JdbcStorage storage;
    /** The transactions of an application that uses the same connections as the storage. */
    private TransactionTemplate transaction;

    @BeforeEach
    void createTable() throws Exception {
        database = new TestDatabase();
        database.createTable("stored_file");
        database.execute("create table letter (id bigint primary key)");
        dataSource = new WatchedDataSource(database.dataSource());
        dataSource.failureAbortsTransaction = true;
        transaction = new TransactionTemplate(new DataSourceTransactionManager(dataSource));
        storage = new JdbcStorage();
    }

    @AfterEach
    void everyConnectionIsClosed() throws Exception {
        database.close();
        assertEquals(0, dataSource.open.get());
    }

    private void open(OpenTransaction openTransaction) throws StorageException {
        storage.setDataSource(dataSource);
        storage.setOpenTransaction(openTransaction);
        storage.init();
        dataSource.calls.clear();
    }

    private void join() throws StorageException {
        storage.setDataSource(new TransactionAwareDataSourceProxy(dataSource));
        storage.setOpenTransaction(OpenTransaction.JOIN);
        storage.init();
        dataSource.calls.clear();
    }

    private String files() throws SQLException {
        return database.query("select count(*) from stored_file");
    }

    private String content(long id) throws Exception {
        return text(storage.readAsStream(id));
    }

    // Autocommit is on

    @Test
    void withAutocommitTheStorageEndsNoTransaction() throws Exception {
        for (OpenTransaction any : OpenTransaction.values()) {
            open(any);

            storage.save(1L, bytes("123"));
            storage.save(1L, bytes("456"));
            storage.readAsStream(1L);
            storage.delete(1L);

            assertEquals(List.of("update", "insert", "update", "select", "delete"), dataSource.calls);
        }
    }

    // REFUSE

    @Test
    void anOpenTransactionIsRefusedAtTheStart() {
        dataSource.autoCommit = false;
        storage.setDataSource(dataSource);

        StorageException e = assertThrows(StorageException.class, storage::init);

        assertEquals(REFUSAL, e.getMessage());
        assertNull(e.getFileId());
        assertThrows(IllegalStateException.class, () -> storage.size(1L));
    }

    @Test
    void anOpenTransactionIsRefusedByEveryMethod() throws Exception {
        storage.setDataSource(dataSource);
        storage.init();
        dataSource.calls.clear();
        dataSource.autoCommit = false;

        for (Executable call : List.<Executable>of(
                () -> storage.save(1L, bytes("123")),
                () -> storage.write(1L, out -> out.write(1)),
                () -> storage.readAsStream(1L),
                () -> storage.read(1L, new ByteArrayOutputStream()),
                () -> storage.size(1L),
                () -> storage.isExists(1L),
                () -> storage.delete(1L))) {
            StorageException e = assertThrows(StorageException.class, call);
            assertEquals(REFUSAL, e.getMessage());
            assertEquals(1L, e.getFileId());
        }

        assertEquals(REFUSAL, assertThrows(StorageException.class, () -> storage.forEachId(id -> {
        })).getMessage());
        assertEquals(List.of(), dataSource.calls);
    }

    // COMMIT

    @Test
    void aPoolWithoutAutocommitIsCommittedAfterEveryMethod() throws Exception {
        dataSource.autoCommit = false;
        open(OpenTransaction.COMMIT);

        storage.save(1L, bytes("123"));
        assertEquals("1", files());
        assertEquals(List.of("update", "setSavepoint", "insert", "releaseSavepoint", "commit"), dataSource.calls);

        dataSource.calls.clear();
        assertEquals("123", content(1L));
        storage.size(1L);
        storage.delete(1L);
        assertEquals("0", files());
        assertEquals(List.of("select", "commit", "select", "commit", "delete", "commit"), dataSource.calls);
    }

    @Test
    void aFailedMethodIsRolledBack() throws Exception {
        dataSource.autoCommit = false;
        open(OpenTransaction.COMMIT);
        storage.save(1L, bytes("123"));
        dataSource.calls.clear();
        SQLException failure = new SQLException("the disk is full", "53100");
        dataSource.hook = call -> {
            if (call.equals("commit")) {
                throw failure;
            }
        };

        StorageException e = assertThrows(StorageException.class, () -> storage.save(1L, bytes("456")));

        assertSame(failure, e.getCause());
        assertEquals(List.of("update", "commit", "rollback"), dataSource.calls);
        dataSource.hook = call -> {
        };
        assertEquals("123", content(1L));
    }

    @Test
    void aFailedRollbackDoesNotHideTheFailure() throws Exception {
        dataSource.autoCommit = false;
        open(OpenTransaction.COMMIT);
        SQLException failure = new SQLException("the disk is full", "53100");
        SQLException rollback = new SQLException("the connection is lost", "08006");
        dataSource.hook = call -> {
            throw call.equals("rollback") ? rollback : failure;
        };

        StorageException e = assertThrows(StorageException.class, () -> storage.delete(1L));

        assertSame(failure, e.getCause());
        assertArrayEquals(new Throwable[]{rollback}, failure.getSuppressed());
    }

    // JOIN

    @Test
    void aJoinedTransactionTakesTheFileWithIt() throws Exception {
        join();

        transaction.executeWithoutResult(status -> {
            try {
                storage.save(1L, bytes("123"));
                assertEquals("123", content(1L));
                assertEquals("0", files(), "nobody else sees it yet");
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        });

        assertEquals("123", content(1L));
        assertEquals(1, Collections.frequency(dataSource.calls, "commit"), "the one of the application");
    }

    @Test
    void aRollbackOfAJoinedTransactionTakesEverythingBack() throws Exception {
        join();
        storage.save(1L, bytes("version 1"));
        storage.save(2L, bytes("deleted"));

        transaction.executeWithoutResult(status -> {
            try {
                storage.save(1L, bytes("version 2"));
                storage.delete(2L);
                storage.save(3L, bytes("new"));
                assertFalse(storage.isExists(2L));
            } catch (Exception e) {
                throw new AssertionError(e);
            }
            status.setRollbackOnly();
        });

        assertEquals("version 1", content(1L));
        assertEquals("deleted", content(2L));
        assertFalse(storage.isExists(3L));
    }

    @Test
    void outsideATransactionAJoiningStorageSavesAtOnce() throws Exception {
        join();

        storage.save(1L, bytes("123"));

        assertEquals("1", files());
    }

    @Test
    void aStagedFileJoinsTheTransactionOfItsCommit() throws Exception {
        join();
        StagedSave staged = storage.stage(1L, bytes("123"));
        assertEquals(List.of(), dataSource.calls, "a staged file is in memory");

        transaction.executeWithoutResult(status -> {
            try {
                staged.commit();
            } catch (StorageException e) {
                throw new AssertionError(e);
            }
            status.setRollbackOnly();
        });

        assertFalse(storage.isExists(1L));
    }

    /**
     * Outside a transaction such a storage would lose every file without a word: nobody commits them.
     */
    @Test
    void aJoiningStorageWarnsOfAutocommitThatIsOffFromTheStart() throws Exception {
        assertEquals(List.of(), warningsOfOpening(OpenTransaction.JOIN));
        dataSource.autoCommit = false;

        assertEquals(List.of("The DataSource of the JdbcStorage over stored_file gives connections with autocommit off. "
                + "It joins their transactions (JOIN): a file saved or deleted outside a transaction is lost, since "
                + "nobody commits it"), warningsOfOpening(OpenTransaction.JOIN));
        assertEquals(List.of(), warningsOfOpening(OpenTransaction.COMMIT));
    }

    private List<String> warningsOfOpening(OpenTransaction openTransaction) throws StorageException {
        try (MemoryLogger memory = MemoryLogger.capture()) {
            open(openTransaction);
            return memory.getEntries().stream().map(entry -> entry.getLevel() + " " + entry.getMessage())
                    .filter(line -> line.startsWith("WARN ")).map(line -> line.substring(5)).toList();
        }
    }

    // Another one saves the same new file first

    /**
     * Inserts the row between the update that found none and the insert of the storage.
     */
    private void anotherInsertsFirst(int times) {
        int[] left = {times};
        dataSource.hook = call -> {
            if (call.equals("insert") && left[0]-- > 0) {
                database.execute("insert into stored_file (id, file_size, saved, content) values (1, 5, "
                        + "timestamp '2026-01-01 00:00:00', " + (TestDatabase.isPostgres() ? "'\\x00'" : "x'00'") + ")");
            }
        };
    }

    @Test
    void aFileThatAnotherInsertedFirstIsReplaced() throws Exception {
        open(OpenTransaction.REFUSE);
        anotherInsertsFirst(1);

        storage.save(1L, bytes("123"));

        assertEquals("123", content(1L));
        assertEquals("1", files());
        assertEquals(List.of("update", "insert", "update", "select"), dataSource.calls);
    }

    /**
     * PostgreSQL refuses everything in a transaction after a failed statement, also what the application does next.
     */
    @Test
    void theInsertThatLostDoesNotBreakTheTransactionOfTheApplication() throws Exception {
        join();
        anotherInsertsFirst(1);

        transaction.executeWithoutResult(status -> {
            try {
                storage.save(1L, bytes("123"));
                storage.save(2L, bytes("456"));
            } catch (Exception e) {
                throw new AssertionError(e);
            }
        });

        assertEquals("123", content(1L));
        assertEquals("456", content(2L));
        assertEquals(List.of("update", "setSavepoint", "insert", "rollback", "update",
                "update", "setSavepoint", "insert", "releaseSavepoint", "commit", "select", "select"), dataSource.calls);
    }

    /**
     * Oracle can't release a savepoint; the file is saved all the same.
     */
    @Test
    void aDriverThatCanNotReleaseASavepointIsFine() throws Exception {
        dataSource.autoCommit = false;
        open(OpenTransaction.COMMIT);
        dataSource.hook = call -> {
            if (call.equals("releaseSavepoint")) {
                throw new SQLException("unsupported feature");
            }
        };

        storage.save(1L, bytes("123"));

        assertEquals("123", content(1L));
    }

    @Test
    void anInsertThatViolatesAnotherConstraintIsGivenUp() throws Exception {
        database.execute("alter table stored_file add constraint small check (file_size < 3)");
        open(OpenTransaction.REFUSE);

        StorageException e = assertThrows(StorageException.class, () -> storage.save(1L, bytes("123")));

        assertTrue(((SQLException) e.getCause()).getSQLState().startsWith("23"));
        assertEquals(10, Collections.frequency(dataSource.calls, "insert"));
        assertEquals("0", files());
    }

    @Test
    void anInsertThatFailsOtherwiseIsNotRepeated() throws Exception {
        open(OpenTransaction.REFUSE);
        for (SQLException failure : List.of(new SQLException("the disk is full", "53100"),
                new SQLException("no state"))) {
            dataSource.calls.clear();
            dataSource.hook = call -> {
                if (call.equals("insert")) {
                    throw failure;
                }
            };

            StorageException e = assertThrows(StorageException.class, () -> storage.save(1L, bytes("123")));

            assertSame(failure, e.getCause());
            assertEquals(List.of("update", "insert"), dataSource.calls);
        }
    }

    @Test
    void savesOfOneNewFileInTransactionsAtOnceAllSucceed() throws Exception {
        dataSource.autoCommit = false;
        open(OpenTransaction.COMMIT);
        List<Throwable> failures = Collections.synchronizedList(new ArrayList<>());

        for (long round = 0; round < 10; round++) {
            long id = round;
            List<Thread> threads = new ArrayList<>();
            for (int i = 0; i < 6; i++) {
                String version = "version " + i;
                threads.add(new Thread(() -> {
                    try {
                        storage.save(id, bytes(version));
                    } catch (Throwable e) {
                        failures.add(e);
                    }
                }));
            }
            threads.forEach(Thread::start);
            for (Thread thread : threads) {
                thread.join();
            }
            assertTrue(content(id).startsWith("version "));
        }

        assertEquals(List.of(), failures);
        assertEquals("10", files());
    }
}
