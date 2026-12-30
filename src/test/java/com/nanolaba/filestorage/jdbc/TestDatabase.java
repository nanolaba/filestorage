package com.nanolaba.filestorage.jdbc;

import org.springframework.jdbc.datasource.DriverManagerDataSource;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.UUID;

/**
 * An empty database for one test: H2 in memory, or, with {@code -Dfilestorage.postgres=jdbc:postgresql://...}, a schema
 * of its own in that PostgreSQL, dropped at the end.
 */
final class TestDatabase implements AutoCloseable {

    private static final String POSTGRES = System.getProperty("filestorage.postgres");

    private final String schema = "test_" + UUID.randomUUID().toString().replace("-", "");
    private final DataSource dataSource;

    TestDatabase() throws SQLException {
        if (POSTGRES == null) {
            dataSource = new DriverManagerDataSource("jdbc:h2:mem:" + schema + ";DB_CLOSE_DELAY=-1");
        } else {
            execute(new DriverManagerDataSource(POSTGRES), "create schema " + schema);
            dataSource = new DriverManagerDataSource(POSTGRES + "&currentSchema=" + schema);
        }
    }

    static boolean isPostgres() {
        return POSTGRES != null;
    }

    /**
     * Gives a new connection every time, with autocommit on.
     */
    DataSource dataSource() {
        return dataSource;
    }

    /**
     * Creates a table as the README shows it.
     */
    void createTable(String name) throws SQLException {
        createTable(name, "");
    }

    /**
     * @param constraint more of the table after its columns, beginning with a comma
     */
    void createTable(String name, String constraint) throws SQLException {
        execute("create table " + name + " (id bigint primary key, file_size bigint not null, "
                + "saved timestamp not null, content " + (isPostgres() ? "bytea" : "blob") + " not null"
                + constraint + ")");
    }

    void execute(String sql) throws SQLException {
        execute(dataSource, sql);
    }

    private static void execute(DataSource dataSource, String sql) throws SQLException {
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }

    /**
     * The first column of the first row as text.
     */
    String query(String sql) throws SQLException {
        try (Connection connection = dataSource.getConnection(); Statement statement = connection.createStatement();
             ResultSet rows = statement.executeQuery(sql)) {
            rows.next();
            return rows.getString(1);
        }
    }

    @Override
    public void close() throws SQLException {
        execute(isPostgres() ? "drop schema " + schema + " cascade" : "shutdown");
    }
}
