package com.nanolaba.filestorage.jdbc;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.TestClock;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.util.List;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The statistics of a {@link JdbcStorage}: what the rows of the table tell.
 */
class JdbcStorageInfoTest {

    private static final Instant START = Instant.parse("2026-03-01T23:30:00Z");
    private static final LocalDate DAY = LocalDate.of(2026, 3, 1);

    private final TestClock clock = new TestClock(START, ZoneOffset.ofHours(5));
    private TestDatabase database;
    private JdbcStorage storage;

    @BeforeEach
    void createStorage() throws Exception {
        database = new TestDatabase();
        database.createTable("stored_file");
        storage = new JdbcStorage();
        storage.setDataSource(database.dataSource());
        storage.clock = clock;
        storage.init();
    }

    @AfterEach
    void closeDatabase() throws Exception {
        database.close();
    }

    private static DayInfo day(LocalDate date, long added, long addedBytes, long files, long bytes) {
        return new DayInfo(date, added, addedBytes, 0, 0, files, bytes, -1, -1, false);
    }

    @Test
    void theTimeIsKeptInUtc() throws Exception {
        storage.save(1L, bytes("123"));

        assertTrue(database.query("select cast(saved as varchar(30)) from stored_file")
                .startsWith("2026-03-01 23:30:00"));
    }

    @Test
    void theFilesAreCountedByTheDayTheyWereSaved() throws Exception {
        storage.save(1L, bytes("12345"));
        storage.save(2L, bytes("123"));
        clock.advance(Duration.ofHours(1));
        storage.save(3L, bytes("1"));
        clock.advance(Duration.ofDays(2));

        IStorageInfo info = storage.getStorageInfo();

        assertEquals(3L, info.getFileCount());
        assertEquals(9L, info.getTotalSize());
        assertEquals(START, info.getCreated());
        assertEquals(ZoneOffset.UTC, info.getZone());
        assertNull(info.getLastRebuild());
        assertEquals(List.of(day(DAY, 2, 8, 2, 8), day(DAY.plusDays(1), 1, 1, 3, 9),
                day(DAY.plusDays(2), 0, 0, 3, 9), day(DAY.plusDays(3), 0, 0, 3, 9)),
                info.getDays(LocalDate.MIN, LocalDate.MAX));
        assertEquals(List.of(day(DAY.plusDays(1), 1, 1, 3, 9)), info.getDays(DAY.plusDays(1), DAY.plusDays(1)));
    }

    @Test
    void onlyTheFilesThatAreThereCount() throws Exception {
        storage.save(1L, bytes("12345"));
        storage.save(2L, bytes("123"));
        IStorageInfo info = storage.getStorageInfo();
        clock.advance(Duration.ofDays(1));

        storage.save(1L, bytes("12"));
        storage.delete(2L);

        assertEquals(1L, info.getFileCount());
        assertEquals(2L, info.getTotalSize());
        assertEquals(List.of(day(DAY, 0, 0, 0, 0), day(DAY.plusDays(1), 1, 2, 1, 2)),
                info.getDays(LocalDate.MIN, LocalDate.MAX));
    }

    @Test
    void anEmptyStorageBeginsWithItsStart() throws Exception {
        clock.advance(Duration.ofDays(1));

        IStorageInfo info = storage.getStorageInfo();

        assertEquals(0L, info.getFileCount());
        assertEquals(0L, info.getTotalSize());
        assertEquals(START, info.getCreated());
        assertEquals(List.of(day(DAY, 0, 0, 0, 0), day(DAY.plusDays(1), 0, 0, 0, 0)),
                info.getDays(LocalDate.MIN, LocalDate.MAX));
    }

    @Test
    void aStorageIsAsOldAsItsOldestFile() throws Exception {
        clock.advance(Duration.ofDays(-2));
        storage.save(1L, bytes("1"));
        clock.advance(Duration.ofDays(1));
        storage.save(2L, bytes("2"));
        clock.set(START);

        assertEquals(START.minus(Duration.ofDays(2)), storage.getStorageInfo().getCreated());
    }

    /**
     * The clock of another machine may run ahead; its files are there all the same.
     */
    @Test
    void aFileFromTheFutureCountsToday() throws Exception {
        storage.save(1L, bytes("1"));
        clock.advance(Duration.ofDays(1));
        storage.save(2L, bytes("22"));
        clock.advance(Duration.ofDays(1));
        storage.save(3L, bytes("333"));
        clock.set(START);

        IStorageInfo info = storage.getStorageInfo();

        assertEquals(3L, info.getFileCount());
        assertEquals(List.of(day(DAY, 3, 6, 3, 6)), info.getDays(LocalDate.MIN, LocalDate.MAX));
    }

    @Test
    void theRebuildChangesNothing() throws Exception {
        storage.save(1L, bytes("123"));

        storage.rebuild();

        assertEquals(1L, storage.getStorageInfo().getFileCount());
        assertEquals(3L, storage.getStorageInfo().getTotalSize());
    }

    @Test
    void aFailureOfTheDatabaseIsNamed() throws Exception {
        IStorageInfo info = storage.getStorageInfo();
        database.execute("drop table stored_file");

        StorageException e = assertThrows(StorageException.class, info::getFileCount);

        assertEquals("Can't count the files in the table stored_file", e.getMessage());
        assertTrue(e.getCause() instanceof SQLException);
        assertNull(e.getFileId());
    }
}
