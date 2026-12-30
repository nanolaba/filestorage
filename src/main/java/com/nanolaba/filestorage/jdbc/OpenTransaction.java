package com.nanolaba.filestorage.jdbc;

/**
 * What a {@link JdbcStorage} does when a connection of its {@code DataSource} has autocommit off. It may be in a
 * transaction of the application, or the pool may give all its connections so: JDBC doesn't tell the two apart, and
 * the wrong guess loses files or breaks the transaction. So the application says which it is.
 * <p>
 * A connection with autocommit on needs no answer: every change is a transaction of its own there.
 */
public enum OpenTransaction {

    /**
     * Refuses to work: every method, {@link JdbcStorage#init()} included, throws a
     * {@link com.nanolaba.filestorage.StorageException}. The default.
     */
    REFUSE,

    /**
     * Takes part in the transaction and leaves its end to the application: the files are saved, replaced and deleted
     * with the commit, and a rollback takes it all back. For a {@code DataSource} that gives the connection of the
     * current transaction, such as the {@code TransactionAwareDataSourceProxy} of Spring. The driver has to allow
     * savepoints in it.
     */
    JOIN,

    /**
     * Commits after every method, or rolls back if it fails. For a pool that gives its connections with autocommit
     * off. Not for connections the application uses in a transaction of its own: that would be committed too.
     */
    COMMIT
}
