package com.nanolaba.filestorage.examples;

import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.jdbc.JdbcStorage;
import com.nanolaba.filestorage.jdbc.OpenTransaction;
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
import org.springframework.jdbc.datasource.TransactionAwareDataSourceProxy;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.annotation.Transactional;

import javax.sql.DataSource;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Files in a table that follow the transactions of Spring by themselves, as the README shows it.
 */
class JdbcExample {

    private AnnotationConfigApplicationContext context;
    private Attachments attachments;
    private IStorage storage;
    private JdbcTemplate jdbc;

    static class Attachments {

        private final IStorage storage;
        private final JdbcTemplate jdbc;

        Attachments(IStorage storage, JdbcTemplate jdbc) {
            this.storage = storage;
            this.jdbc = jdbc;
        }

        // nrg:begin:jdbc-attach
        @Transactional(rollbackFor = StorageException.class)            // a checked exception: no rollback without it
        public void attach(long documentId, long fileId, InputStream upload) throws StorageException {
            SaveResult saved = storage.save(fileId, upload);
            jdbc.update("insert into attachment (document_id, file_id, sha256) values (?, ?, ?)",
                    documentId, fileId, saved.getSha256());             // if it fails, the file is not saved either
        }
        // nrg:end:jdbc-attach
    }

    @Configuration
    @EnableTransactionManagement
    static class Config {

        @Bean
        DataSource dataSource() {
            return new DriverManagerDataSource("jdbc:h2:mem:files;DB_CLOSE_DELAY=-1");
        }

        // nrg:begin:jdbc-storage
        @Bean(initMethod = "init")
        public JdbcStorage storage(DataSource dataSource) {
            JdbcStorage storage = new JdbcStorage();
            storage.setDataSource(new TransactionAwareDataSourceProxy(dataSource));     // the connection of the
            storage.setOpenTransaction(OpenTransaction.JOIN);                           // transaction, if there is one
            storage.setTable("stored_file");
            return storage;
        }
        // nrg:end:jdbc-storage

        @Bean
        PlatformTransactionManager transactionManager(DataSource dataSource) {
            return new DataSourceTransactionManager(dataSource);
        }

        @Bean
        JdbcTemplate jdbcTemplate(DataSource dataSource) {
            return new JdbcTemplate(dataSource);
        }

        @Bean
        Attachments attachments(IStorage storage, JdbcTemplate jdbc) {
            return new Attachments(storage, jdbc);
        }
    }

    @BeforeEach
    void start() {
        jdbc = new JdbcTemplate(new Config().dataSource());
        jdbc.execute("create table stored_file (id bigint primary key, file_size bigint not null, "
                + "saved timestamp not null, content blob not null)");
        jdbc.execute("create table attachment (document_id bigint, file_id bigint primary key, sha256 varchar(64))");
        context = new AnnotationConfigApplicationContext(Config.class);
        attachments = context.getBean(Attachments.class);
        storage = context.getBean(IStorage.class);
    }

    @AfterEach
    void stop() {
        context.close();
        jdbc.execute("shutdown");
    }

    @Test
    void theFileIsSavedWithItsRow() throws Exception {
        attachments.attach(1L, 10L, input("scan"));

        assertEquals("scan", text(10L));
        assertEquals(1, jdbc.queryForObject("select count(*) from attachment", Integer.class));
    }

    @Test
    void aFailedInsertTakesTheFileBack() throws Exception {
        attachments.attach(1L, 10L, input("scan"));

        assertThrows(DuplicateKeyException.class, () -> attachments.attach(2L, 10L, input("another")));

        assertEquals("scan", text(10L));
    }

    @Test
    void aFileThatIsTooLargeRollsTheTransactionBack() {
        InputStream large = new ByteArrayInputStream(new byte[10 * 1024 * 1024 + 1]);

        assertThrows(StorageException.class, () -> attachments.attach(1L, 10L, large));

        assertEquals(0, jdbc.queryForObject("select count(*) from attachment", Integer.class));
    }

    @Test
    void outsideATransactionTheFileIsSavedAtOnce() throws Exception {
        assertFalse(storage.isExists(10L));

        storage.save(10L, input("scan"));

        assertEquals("scan", text(10L));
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
