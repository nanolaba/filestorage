package com.nanolaba.filestorage.jdbc;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.FileTail;
import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.SaveResult;
import com.nanolaba.filestorage.StagedSave;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;
import com.nanolaba.filestorage.StorageFileNotFoundException;
import com.nanolaba.filestorage.util.DayChanges;
import com.nanolaba.filestorage.util.DayHistory;
import com.nanolaba.filestorage.util.FirstBytesOutputStream;
import com.nanolaba.filestorage.util.Sha256;
import com.nanolaba.logging.LOG;

import javax.sql.DataSource;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Savepoint;
import java.time.Clock;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.regex.Pattern;
import java.util.stream.LongStream;

/**
 * Keeps small files as rows of one table of a database: for an application that has a database but no good place for
 * files, as several instances without a shared disk. The files are in the backup of the database, and with
 * {@link OpenTransaction#JOIN} they follow the transaction of the application: a rollback takes them back.
 * <p>
 * The table must be there; {@link #init()} creates nothing. In PostgreSQL:
 * <pre>{@code
 * create table stored_file (
 *     id        bigint primary key,
 *     file_size bigint not null,
 *     saved     timestamp not null,    -- in UTC
 *     content   bytea not null         -- blob in H2
 * );
 * }</pre>
 * It needs the primary key: without it two saves of a new file at the same time may leave two rows. The statements are
 * plain SQL; the library is tested with PostgreSQL and H2.
 * <p>
 * A file is in memory as a whole while it is saved or read, since drivers often do that anyway. So there is a
 * {@link #setMaxFileSize largest size}, and a longer content is refused with a {@link StorageException}; the previous
 * version stays. A stream of {@link #readAsStream} holds no connection.
 * <p>
 * Several instances and processes may use one table. {@link #getStorageInfo()} counts the rows on every call; no
 * history of the deleted files is kept.
 * <p>
 * Configure it with the setters and call {@link #init()} before use; the other methods throw
 * {@link IllegalStateException} before that. There is nothing to close: the {@code DataSource} belongs to the
 * application.
 */
public class JdbcStorage implements IStorage {

    private static final int MAX_FILE_SIZE = 1024 * 1024 * 1024;

    private static final Pattern TABLE = Pattern.compile("[A-Za-z_][A-Za-z0-9_$]*(\\.[A-Za-z_][A-Za-z0-9_$]*){0,2}");

    /**
     * How often a save tries when others insert and delete the same file between its update and its insert.
     */
    private static final int SAVE_ATTEMPTS = 10;

    /**
     * Gives the time of the files; the tests set another one.
     */
    Clock clock = Clock.systemUTC();

    private DataSource dataSource;
    private String table = "stored_file";
    private int maxFileSize = 10 * 1024 * 1024;
    private OpenTransaction openTransaction = OpenTransaction.REFUSE;

    private volatile Opened opened;

    /**
     * The storage as {@link #init()} opened it, which later changes of the settings don't touch.
     *
     * @param since when it was opened
     */
    private record Opened(DataSource dataSource, String table, int maxFileSize, OpenTransaction openTransaction,
                          Instant since) {
    }

    /**
     * What to do with a connection.
     */
    private interface Work<T> {
        T run(Connection connection) throws SQLException;
    }

    /**
     * A file as the table has it.
     */
    private record Row(long size, byte[] content) {
    }

    /**
     * A storage with the defaults: set at least the {@link #setDataSource DataSource}, then call {@link #init()}.
     */
    public JdbcStorage() {
    }

    /**
     * Where the connections come from.
     *
     * @return the {@code DataSource} as it was set, or {@code null} if it was not
     */
    public DataSource getDataSource() {
        return dataSource;
    }

    /**
     * Where the connections come from, one for each call of a method; use a pool. Required before {@link #init()}.
     *
     * @param dataSource the {@code DataSource} of the database that has the table
     */
    public void setDataSource(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    /**
     * The table of the files.
     *
     * @return its name, see {@link #setTable}
     */
    public String getTable() {
        return table;
    }

    /**
     * The table of the files; {@code stored_file} by default. The name goes into the statements as it is, without
     * quotes, so it may only have letters of the Latin alphabet, digits, {@code _} and {@code $}, with a schema before
     * a dot if it needs one.
     *
     * @param table the name of the table, such as {@code stored_file} or {@code app.stored_file}
     * @throws IllegalArgumentException if it is not such a name
     * @throws NullPointerException if it is {@code null}
     */
    public void setTable(String table) {
        if (!TABLE.matcher(Objects.requireNonNull(table, "table")).matches()) {
            throw new IllegalArgumentException("The table must be a name of letters, digits, _ and $, with a schema "
                    + "before a dot if it needs one: " + table);
        }
        this.table = table;
    }

    /**
     * The size of the largest file.
     *
     * @return the size in bytes, see {@link #setMaxFileSize}
     */
    public int getMaxFileSize() {
        return maxFileSize;
    }

    /**
     * The size of the largest file that is saved; 10 MB by default. Every save and every read holds its file in
     * memory, so it bounds the memory of a call. A file that is there already is read whatever its size.
     *
     * @param maxFileSize the size in bytes, up to 1 GB
     * @throws IllegalArgumentException if it is not positive or more than 1 GB
     */
    public void setMaxFileSize(int maxFileSize) {
        if (maxFileSize <= 0 || maxFileSize > MAX_FILE_SIZE) {
            throw new IllegalArgumentException("The largest file must have 1 to " + MAX_FILE_SIZE + " bytes: "
                    + maxFileSize);
        }
        this.maxFileSize = maxFileSize;
    }

    /**
     * What to do with a connection whose autocommit is off.
     *
     * @return the answer, see {@link #setOpenTransaction}
     */
    public OpenTransaction getOpenTransaction() {
        return openTransaction;
    }

    /**
     * What to do with a connection whose autocommit is off, which may be in a transaction of the application:
     * {@link OpenTransaction#REFUSE} by default.
     *
     * @param openTransaction whether to refuse it, to join its transaction or to commit it
     * @throws NullPointerException if it is {@code null}
     */
    public void setOpenTransaction(OpenTransaction openTransaction) {
        this.openTransaction = Objects.requireNonNull(openTransaction, "openTransaction");
    }

    /**
     * Checks that the table and its columns are there. It creates and changes nothing.
     *
     * @throws StorageException if the table can't be read or has other columns, or the connection has autocommit off
     *                          and nothing says {@link #setOpenTransaction what to do with it}
     * @throws IllegalStateException if the {@link #setDataSource DataSource} is not set
     */
    public void init() throws StorageException {
        if (dataSource == null) {
            throw new IllegalStateException("The DataSource of the JdbcStorage is not set");
        }
        Opened storage = new Opened(dataSource, table, maxFileSize, openTransaction, clock.instant());
        boolean autoCommit = run(storage, null, "Can't use the table " + table
                + ": it needs the columns id, file_size, saved and content", connection -> {
            try (PreparedStatement select = connection.prepareStatement(
                    "select id, file_size, saved, content from " + table + " where id is null")) {
                select.executeQuery();
            }
            return connection.getAutoCommit();
        });
        if (!autoCommit && openTransaction == OpenTransaction.JOIN) {
            LOG.warn("The DataSource of the JdbcStorage over " + table + " gives connections with autocommit off. It "
                    + "joins their transactions (JOIN): a file saved or deleted outside a transaction is lost, since "
                    + "nobody commits it");
        }
        opened = storage;
    }

    private Opened opened() {
        Opened storage = opened;
        if (storage == null) {
            throw new IllegalStateException("JdbcStorage.init() was not called");
        }
        return storage;
    }

    private static <T> T run(Opened storage, Long id, String failure, Work<T> work) throws StorageException {
        try (Connection connection = storage.dataSource().getConnection()) {
            if (connection.getAutoCommit() || storage.openTransaction() == OpenTransaction.JOIN) {
                return work.run(connection);
            }
            if (storage.openTransaction() == OpenTransaction.COMMIT) {
                return runAndCommit(connection, work);
            }
            throw new StorageException("The DataSource of this JdbcStorage gave a connection with autocommit off: it "
                    + "is in a transaction of the application, or the pool gives all its connections so. Say which "
                    + "with setOpenTransaction: JOIN for the first, COMMIT for the second", id);
        } catch (SQLException e) {
            throw new StorageException(failure, e, id);
        }
    }

    /**
     * After reading too: a select begins a transaction as well, which must not go back to the pool.
     */
    private static <T> T runAndCommit(Connection connection, Work<T> work) throws SQLException {
        try {
            T result = work.run(connection);
            connection.commit();
            return result;
        } catch (SQLException | RuntimeException e) {
            try {
                connection.rollback();
            } catch (SQLException rollback) {
                e.addSuppressed(rollback);
            }
            throw e;
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * A content longer than {@link #setMaxFileSize allowed} is refused.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public SaveResult save(Long id, InputStream in) throws StorageException {
        try (StagedSave staged = stage(id, in)) {
            staged.commit();
            return staged.getResult();
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * A content longer than {@link #setMaxFileSize allowed} is refused.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public SaveResult write(Long id, ContentWriter writer) throws StorageException {
        Objects.requireNonNull(id, "id");
        FirstBytesOutputStream content = new FirstBytesOutputStream(opened().maxFileSize() + 1);
        try {
            writer.writeTo(content);
        } catch (IOException e) {
            throw new StorageException("Can't save file for id '" + id + "'", e, id);
        }
        return save(id, new ByteArrayInputStream(content.toByteArray()));
    }

    /**
     * {@inheritDoc}
     * <p>
     * The content is kept in memory until {@link StagedSave#commit()} writes it; one longer than
     * {@link #setMaxFileSize allowed} is refused. A storage that {@link OpenTransaction#JOIN joins} the transaction of
     * the application needs no staging: {@link #save} follows the transaction by itself.
     *
     * @throws NullPointerException if {@code id} is {@code null}
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public StagedSave stage(Long id, InputStream in) throws StorageException {
        Opened storage;
        byte[] content;
        try (in) {
            Objects.requireNonNull(id, "id");
            storage = opened();
            content = in.readNBytes(storage.maxFileSize() + 1);
        } catch (IOException e) {
            throw new StorageException("Can't save file for id '" + id + "'", e, id);
        }
        if (content.length > storage.maxFileSize()) {
            throw new StorageException("The content for id '" + id + "' is longer than " + storage.maxFileSize()
                    + " bytes, the maxFileSize of this JdbcStorage", id);
        }
        return new Staged(storage, id, content);
    }

    private final class Staged implements StagedSave {

        private final Opened storage;
        private final Long id;
        private final byte[] content;
        private final SaveResult result;
        private boolean committed;
        private boolean discarded;

        Staged(Opened storage, Long id, byte[] content) {
            this.storage = storage;
            this.id = id;
            this.content = content;
            this.result = new SaveResult(content.length, Sha256.hex(content));
        }

        @Override
        public SaveResult getResult() {
            return result;
        }

        @Override
        public void commit() throws StorageException {
            if (committed || discarded) {
                throw new IllegalStateException("The file for id '" + id + "' is "
                        + (committed ? "committed" : "discarded") + " already");
            }
            run(storage, id, "Can't save file for id '" + id + "'", connection -> {
                replace(connection, storage.table(), id, content);
                return null;
            });
            committed = true;
        }

        @Override
        public void discard() {
            if (!committed) {
                discarded = true;
            }
        }
    }

    /**
     * An update, and an insert if there was no row: every database knows them, unlike a statement that does both. If
     * another transaction inserts the row in between, the insert fails and the update has a row now. A failed insert
     * makes PostgreSQL refuse everything else in the transaction, which may be the one of the application: hence the
     * savepoint.
     */
    private void replace(Connection connection, String table, long id, byte[] content) throws SQLException {
        String update = "update " + table + " set file_size = ?, saved = ?, content = ? where id = ?";
        String insert = "insert into " + table + " (file_size, saved, content, id) values (?, ?, ?, ?)";
        for (int attempt = 1; change(connection, update, id, content) == 0; attempt++) {
            Savepoint savepoint = connection.getAutoCommit() ? null : connection.setSavepoint();
            try {
                change(connection, insert, id, content);
                release(connection, savepoint);
                return;
            } catch (SQLException e) {
                if (attempt == SAVE_ATTEMPTS || !isConstraintViolation(e)) {
                    throw e;
                }
                if (savepoint != null) {
                    connection.rollback(savepoint);
                }
            }
        }
    }

    /**
     * The class of the SQLSTATE and not the class of the exception, which the driver of PostgreSQL doesn't use.
     */
    private static boolean isConstraintViolation(SQLException e) {
        return String.valueOf(e.getSQLState()).startsWith("23");
    }

    /**
     * A transaction that saves many files would collect their savepoints.
     */
    private static void release(Connection connection, Savepoint savepoint) {
        if (savepoint != null) {
            try {
                connection.releaseSavepoint(savepoint);
            } catch (SQLException e) {
                // Some drivers can't: it goes with the transaction then.
            }
        }
    }

    private int change(Connection connection, String sql, long id, byte[] content) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, content.length);
            statement.setObject(2, LocalDateTime.ofInstant(clock.instant(), ZoneOffset.UTC));
            statement.setBytes(3, content);
            statement.setLong(4, id);
            return statement.executeUpdate();
        }
    }

    private byte[] get(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        Opened storage = opened();
        Row row = run(storage, id, "Can't read file for id '" + id + "'", connection -> {
            try (PreparedStatement select = connection.prepareStatement(
                    "select file_size, content from " + storage.table() + " where id = ?")) {
                select.setLong(1, id);
                try (ResultSet rows = select.executeQuery()) {
                    return rows.next() ? new Row(rows.getLong(1), rows.getBytes(2)) : null;
                }
            }
        });
        if (row == null) {
            throw new StorageFileNotFoundException(id);
        }
        // A column too short for the content cuts it off in some databases, without an error.
        if (row.content() == null || row.content().length != row.size()) {
            throw new StorageFileDamagedException(id);
        }
        return row.content();
    }

    @Override
    public void read(Long id, OutputStream out) throws StorageException {
        byte[] content = get(id);
        try {
            out.write(content);
        } catch (IOException e) {
            throw new StorageException("Can't read file for id '" + id + "'", e, id);
        }
    }

    /**
     * {@inheritDoc}
     * <p>
     * The content is in memory: the stream holds no connection, also if nobody closes it.
     */
    @Override
    public InputStream readAsStream(Long id) throws StorageException {
        return new ByteArrayInputStream(get(id));
    }

    /**
     * {@inheritDoc}
     * <p>
     * It reads the whole file from the database.
     */
    @Override
    public FileTail readTail(Long id, int maxBytes) throws StorageException {
        byte[] content = get(id);
        return new FileTail(content.length, Arrays.copyOfRange(content,
                content.length - Math.min(maxBytes, content.length), content.length));
    }

    /**
     * The size of a file, or {@code null} if there is no such file.
     */
    private Long findSize(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        Opened storage = opened();
        return run(storage, id, "Can't read the size of the file for id '" + id + "'", connection -> {
            try (PreparedStatement select = connection.prepareStatement(
                    "select file_size from " + storage.table() + " where id = ?")) {
                select.setLong(1, id);
                try (ResultSet rows = select.executeQuery()) {
                    return rows.next() ? rows.getLong(1) : null;
                }
            }
        });
    }

    @Override
    public long size(Long id) throws StorageException {
        Long size = findSize(id);
        return size == null ? 0L : size;
    }

    @Override
    public boolean isExists(Long id) throws StorageException {
        return findSize(id) != null;
    }

    @Override
    public void delete(Long id) throws StorageException {
        Objects.requireNonNull(id, "id");
        Opened storage = opened();
        run(storage, id, "Can't delete file for id '" + id + "'", connection -> {
            try (PreparedStatement delete = connection.prepareStatement(
                    "delete from " + storage.table() + " where id = ?")) {
                delete.setLong(1, id);
                delete.executeUpdate();
            }
            return null;
        });
    }

    /**
     * {@inheritDoc}
     * <p>
     * The ids are read from the table before the first call of the action, which may use the storage.
     */
    @Override
    public void forEachId(IdAction action) throws StorageException {
        Opened storage = opened();
        long[] ids = run(storage, null, "Can't list the files in the table " + storage.table(), connection -> {
            LongStream.Builder found = LongStream.builder();
            try (PreparedStatement select = connection.prepareStatement("select id from " + storage.table());
                 ResultSet rows = select.executeQuery()) {
                while (rows.next()) {
                    found.add(rows.getLong(1));
                }
            }
            return found.build().toArray();
        });
        for (long id : ids) {
            action.accept(id);
        }
    }

    /**
     * Does nothing: the rows are counted on every call of {@link #getStorageInfo()}.
     */
    @Override
    public void rebuild() throws StorageException {
        // Nothing is kept that could be wrong.
    }

    /**
     * {@inheritDoc}
     * <p>
     * Its methods read the whole table, but not the contents, on every call. A file counts on the day it was saved, in
     * UTC. The deleted and the replaced ones are not known, so {@link DayInfo#exact()} is false; and the storage is as
     * old as its oldest file, or, if that is younger, as this instance.
     *
     * @throws IllegalStateException if {@link #init()} was not called
     */
    @Override
    public IStorageInfo getStorageInfo() throws StorageException {
        return new Info(opened());
    }

    private final class Info implements IStorageInfo {

        private final Opened storage;

        Info(Opened storage) {
            this.storage = storage;
        }

        private LocalDate today() {
            return LocalDate.ofInstant(clock.instant(), ZoneOffset.UTC);
        }

        private DayHistory count() throws StorageException {
            LocalDate today = today();
            DayHistory history = new DayHistory(storage.since(), null, ZoneOffset.UTC);
            run(storage, null, "Can't count the files in the table " + storage.table(), connection -> {
                try (PreparedStatement select = connection.prepareStatement("select cast(saved as date), count(*), "
                        + "sum(file_size), min(saved) from " + storage.table() + " group by cast(saved as date)");
                     ResultSet rows = select.executeQuery()) {
                    DayChanges files = new DayChanges();
                    while (rows.next()) {
                        LocalDate day = rows.getObject(1, LocalDate.class);
                        // The clock of another machine may run ahead.
                        files.saved(day.isAfter(today) ? today : day, rows.getLong(2), rows.getLong(3));
                        history.lowerCreated(rows.getObject(4, LocalDateTime.class).toInstant(ZoneOffset.UTC));
                    }
                    history.apply(files);
                }
                return null;
            });
            return history;
        }

        @Override
        public long getFileCount() throws StorageException {
            return count().files(new DayChanges());
        }

        @Override
        public long getTotalSize() throws StorageException {
            return count().bytes(new DayChanges());
        }

        @Override
        public Instant getCreated() throws StorageException {
            return count().created();
        }

        @Override
        public Instant getLastRebuild() {
            return null;
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public List<DayInfo> getDays(LocalDate from, LocalDate to) throws StorageException {
            return count().days(from, to, today(), new DayChanges());
        }
    }
}
