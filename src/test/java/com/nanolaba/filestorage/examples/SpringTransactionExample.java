package com.nanolaba.filestorage.examples;

import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.memory.MemoryStorage;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.UnexpectedRollbackException;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import javax.sql.DataSource;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * A file that follows a transaction of Spring, as the README shows it, with the transactions of Spring itself over a
 * database in memory.
 */
class SpringTransactionExample {

    private AnnotationConfigApplicationContext context;
    private Attachments attachments;
    private Storage storage;
    private JdbcTemplate jdbc;
    private TransactionTemplate transaction;

    static class Attachments {

        private final IStorage storage;
        private final JdbcTemplate jdbc;

        Attachments(IStorage storage, JdbcTemplate jdbc) {
            this.storage = storage;
            this.jdbc = jdbc;
        }

        // nrg:begin:spring-transaction
        @Transactional(rollbackFor = StorageException.class)            // a checked exception: no rollback without it
        public void attach(long documentId, long fileId, InputStream upload) throws StorageException {
            StagedSave staged = storage.stage(fileId, upload);          // written, not shown yet
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    try {
                        staged.commit();                                // the file appears
                    } catch (StorageException e) {
                        throw new IllegalStateException("The row is saved, its file is not: " + fileId, e);
                    }
                }

                @Override
                public void afterCompletion(int status) {
                    staged.close();                                     // or, after a rollback, is thrown away
                }
            });
            jdbc.update("insert into attachment (document_id, file_id, sha256) values (?, ?, ?)",
                    documentId, fileId, staged.getResult().getSha256());
        }
        // nrg:end:spring-transaction
    }

    @Configuration
    @EnableTransactionManagement
    static class Config {

        @Bean
        DataSource dataSource() {
            return new DriverManagerDataSource("jdbc:h2:mem:attachments;DB_CLOSE_DELAY=-1");
        }

        @Bean
        PlatformTransactionManager transactionManager(DataSource dataSource) {
            return new DataSourceTransactionManager(dataSource);
        }

        @Bean
        JdbcTemplate jdbcTemplate(DataSource dataSource) {
            return new JdbcTemplate(dataSource);
        }

        @Bean
        Storage storage() {
            return new Storage();
        }

        @Bean
        Attachments attachments(IStorage storage, JdbcTemplate jdbc) {
            return new Attachments(storage, jdbc);
        }
    }

    /**
     * Counts the staged files that are neither committed nor discarded, and fails their commits on request.
     */
    static class Storage extends MemoryStorage {

        private int pending;
        private boolean commitFails;

        @Override
        public StagedSave stage(Long id, InputStream in) throws StorageException {
            StagedSave staged = super.stage(id, in);
            pending++;
            return new StagedSave() {
                private boolean over;

                @Override
                public SaveResult getResult() {
                    return staged.getResult();
                }

                @Override
                public void commit() throws StorageException {
                    if (commitFails) {
                        throw new StorageException("disk failure", id);
                    }
                    staged.commit();
                    end();
                }

                @Override
                public void discard() {
                    staged.discard();
                    end();
                }

                private void end() {
                    if (!over) {
                        over = true;
                        pending--;
                    }
                }
            };
        }
    }

    @BeforeEach
    void start() {
        context = new AnnotationConfigApplicationContext(Config.class);
        attachments = context.getBean(Attachments.class);
        storage = context.getBean(Storage.class);
        jdbc = context.getBean(JdbcTemplate.class);
        transaction = new TransactionTemplate(context.getBean(PlatformTransactionManager.class));
        jdbc.execute("create table attachment (document_id bigint, file_id bigint primary key, sha256 varchar(64))");
    }

    @AfterEach
    void stop() {
        assertEquals(0, storage.pending, "every staged file is committed or discarded");
        jdbc.execute("drop all objects");
        context.close();
    }

    @Test
    void theFileAppearsAfterTheCommit() throws Exception {
        assertNotEquals(Attachments.class, attachments.getClass(), "Spring runs the method in a transaction");

        transaction.executeWithoutResult(status -> {
            attach(1L, 10L, "scan");
            assertEquals(1, rows());
            assertFalse(exists(10L), "the transaction has not committed yet");
        });

        assertEquals(1, rows());
        assertEquals("scan", text(10L));

        attachments.attach(1L, 11L, input("letter"));               // a transaction of its own
        assertEquals("letter", text(11L));
    }

    @Test
    void aRollbackThrowsTheFileAway() throws Exception {
        transaction.executeWithoutResult(status -> {
            attach(1L, 10L, "scan");
            status.setRollbackOnly();
        });

        assertEquals(0, rows());
        assertFalse(storage.isExists(10L));
    }

    @Test
    void aFailedInsertKeepsThePreviousVersion() throws Exception {
        attachments.attach(1L, 10L, input("scan"));

        assertThrows(DuplicateKeyException.class, () -> attachments.attach(2L, 10L, input("another")));

        assertEquals(1, rows());
        assertEquals("scan", text(10L));
    }

    @Test
    void aFileThatCannotBeWrittenRollsTheTransactionBack() {
        InputStream broken = new InputStream() {
            @Override
            public int read() throws IOException {
                throw new IOException("the upload was cut off");
            }
        };

        assertThrows(UnexpectedRollbackException.class, () -> transaction.executeWithoutResult(status -> {
            jdbc.update("insert into attachment (document_id, file_id) values (1, 9)");
            assertThrows(StorageException.class, () -> attachments.attach(1L, 10L, broken));
        }));

        assertEquals(0, rows());
    }

    @Test
    void theCallerLearnsThatTheFileDidNotFollowItsRow() throws Exception {
        storage.commitFails = true;

        IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> attachments.attach(1L, 10L, input("scan")));

        assertInstanceOf(StorageException.class, e.getCause());
        assertEquals(1, rows());
        assertFalse(storage.isExists(10L));
    }

    @Test
    void withoutATransactionNothingIsSaved() throws Exception {
        Attachments called = new Attachments(new MemoryStorage(), jdbc);    // as a call past the proxy of Spring

        assertThrows(IllegalStateException.class, () -> called.attach(1L, 10L, input("scan")));

        assertEquals(0, rows());
    }

    private void attach(long documentId, long fileId, String text) {
        try {
            attachments.attach(documentId, fileId, input(text));
        } catch (StorageException e) {
            throw new AssertionError(e);
        }
    }

    private boolean exists(long id) {
        try {
            return storage.isExists(id);
        } catch (StorageException e) {
            throw new AssertionError(e);
        }
    }

    private int rows() {
        return jdbc.queryForObject("select count(*) from attachment", Integer.class);
    }

    private String text(long id) throws Exception {
        try (InputStream in = storage.readAsStream(id)) {
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }

    private static InputStream input(String text) {
        return new ByteArrayInputStream(text.getBytes(StandardCharsets.UTF_8));
    }
}
