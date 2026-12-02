package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.TestClock;
import com.nanolaba.filestorage.util.DayChanges;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FileStorageStatisticsTest {

    private static final Duration DAY = Duration.ofDays(1);

    @TempDir
    Path tempDir;

    /**
     * A storage that counts its changes, with a flush interval long enough that only the test flushes it.
     */
    static FileStorage tracked(Path root, Clock clock) throws Exception {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(root.toString());
        storage.setTrackStatistics(true);
        storage.setStatisticsFlushInterval(Duration.ofHours(1));
        storage.setRebuildTime(null);
        storage.setStatisticsZone(ZoneOffset.UTC);
        storage.setClock(clock);
        storage.init();
        return storage;
    }

    /**
     * Saves the file and dates it by the clock, as a save with a real clock does.
     */
    static void saveAt(FileStorage storage, long id, String text, Clock clock) throws Exception {
        storage.save(id, bytes(text));
        Files.setLastModifiedTime(file(storage, id), FileTime.from(clock.instant()));
    }

    static FileStorageInfo info(FileStorage storage) throws StorageException {
        return (FileStorageInfo) storage.getStorageInfo();
    }

    private static Path file(FileStorage storage, long id) {
        return storage.getFileForId(storage.getRootDirectory(), id).toPath();
    }

    private static List<DayInfo> allDays(FileStorage storage) throws StorageException {
        return info(storage).getDays(LocalDate.MIN, LocalDate.MAX);
    }

    private static DayInfo today(FileStorage storage) throws StorageException {
        List<DayInfo> days = allDays(storage);
        return days.get(days.size() - 1);
    }

    private static void write(Path file, String text, Instant modified) throws IOException {
        Files.createDirectories(file.getParent());
        Files.writeString(file, text);
        Files.setLastModifiedTime(file, FileTime.from(modified));
    }

    private static boolean statisticsThreadRuns(Path root) {
        String name = "filestorage-statistics " + root.toAbsolutePath().normalize();
        return Thread.getAllStackTraces().keySet().stream().anyMatch(t -> t.isAlive() && t.getName().equals(name));
    }

    private static void waitUntil(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "timed out waiting until " + what);
            Thread.sleep(10);
        }
    }

    @Test
    void statisticsAreOffByDefault() throws Exception {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(tempDir.toString());
        storage.init();

        storage.save(1L, bytes("123"));
        storage.save(2L, bytes("45"));
        storage.delete(1L);
        assertFalse(statisticsThreadRuns(tempDir));
        storage.close();

        assertFalse(Files.exists(tempDir.resolve("info.properties")));
        assertFalse(Files.exists(tempDir.resolve("statistics")));
        assertFalse(storage.isTrackStatistics());
    }

    @Test
    void theFlushIntervalMustBePositive() {
        FileStorage storage = new FileStorage();

        assertThrows(IllegalArgumentException.class, () -> storage.setStatisticsFlushInterval(Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> storage.setStatisticsFlushInterval(Duration.ofSeconds(-1)));
        assertThrows(IllegalArgumentException.class, () -> storage.setStatisticsFlushInterval(null));
        storage.setRebuildTime(null);
    }

    @Test
    void eachDayCountsItsSavesReplacementsAndDeletes() throws Exception {
        TestClock clock = new TestClock(Instant.now(), ZoneOffset.UTC);
        LocalDate day1 = LocalDate.now(clock);
        try (FileStorage storage = tracked(tempDir, clock)) {
            saveAt(storage, 1, "12345", clock);
            clock.advance(DAY);
            saveAt(storage, 1, "12", clock);
            saveAt(storage, 2, "123", clock);
            clock.advance(DAY);
            storage.delete(2L);

            assertEquals(List.of(
                    new DayInfo(day1, 1, 5, 0, 0, 1, 5, -1, -1, false),
                    new DayInfo(day1.plusDays(1), 2, 5, 1, 5, 2, 5, -1, -1, true),
                    new DayInfo(day1.plusDays(2), 0, 0, 1, 3, 1, 2, -1, -1, true)),
                    info(storage).getDays(day1, LocalDate.MAX));
            assertEquals(1L, info(storage).getFileCount());
            assertEquals(2L, info(storage).getTotalSize());
        }
    }

    @Test
    void aSaveWritesNothingUntilTheFlush() throws Exception {
        try (FileStorage storage = tracked(tempDir, Clock.systemUTC())) {
            storage.save(1L, bytes("123"));
            storage.delete(1L);
            storage.save(2L, bytes("45"));

            assertFalse(Files.exists(tempDir.resolve("statistics")));
            assertFalse(Files.exists(tempDir.resolve("info.properties")));

            info(storage).flush();

            assertTrue(Files.exists(tempDir.resolve("statistics").resolve("statistics.properties")));
            assertTrue(Files.exists(tempDir.resolve("info.properties")));
        }
    }

    @Test
    void theStatisticsSurviveARestart() throws Exception {
        TestClock clock = new TestClock(Instant.now(), ZoneOffset.UTC);
        FileStorage first = tracked(tempDir, clock);
        saveAt(first, 1, "12345", clock);
        clock.advance(DAY);
        saveAt(first, 2, "123", clock);
        first.delete(1L);
        first.close();

        try (FileStorage second = tracked(tempDir, clock)) {
            assertEquals(allDays(first), allDays(second));
            assertEquals(1L, info(second).getFileCount());
            assertEquals(3L, info(second).getTotalSize());
            assertEquals(info(first).getCreated(), info(second).getCreated());
        }
    }

    /**
     * The flush waits for the statistics of the root, which another process may hold for long; a save only counts.
     */
    @Test
    void aSaveDoesNotWaitForAFlush() throws Exception {
        try (FileStorage storage = tracked(tempDir, Clock.systemUTC())) {
            storage.save(1L, bytes("123"));
            Thread flusher = new Thread(() -> {
                try {
                    info(storage).flush();
                } catch (StorageException e) {
                    throw new IllegalStateException(e);
                }
            });

            new StatisticsFiles(tempDir).locked(() -> {
                flusher.start();
                try {
                    waitUntil(() -> flusher.getState() == Thread.State.WAITING, "the flush waits for the lock");
                } catch (InterruptedException e) {
                    throw new IllegalStateException(e);
                }
                assertTimeoutPreemptively(Duration.ofSeconds(2), () -> storage.save(2L, bytes("45")));
                assertTrue(flusher.isAlive(), "the flush has not waited");
                return null;
            });
            flusher.join(10_000);

            assertFalse(flusher.isAlive());
            assertEquals(2L, info(storage).getFileCount());
            assertTrue(Files.exists(tempDir.resolve("statistics").resolve("statistics.properties")));
        }
    }

    @Test
    void twoInstancesAddUpTheirChanges() throws Exception {
        try (FileStorage a = tracked(tempDir, Clock.systemUTC());
             FileStorage b = tracked(tempDir, Clock.systemUTC())) {
            a.save(1L, bytes("1"));
            b.save(2L, bytes("22"));
            info(a).flush();
            info(b).flush();

            try (FileStorage c = tracked(tempDir, Clock.systemUTC())) {
                assertEquals(2L, info(c).getFileCount());
                assertEquals(3L, info(c).getTotalSize());
            }
        }
    }

    @Test
    void unflushedChangesAreLostAndTheWalkRestoresTheTotals() throws Exception {
        FileStorage abandoned = tracked(tempDir, Clock.systemUTC());
        try {
            for (long id = 1; id <= 3; id++) {
                abandoned.save(id, bytes("x"));
            }

            try (FileStorage storage = tracked(tempDir, Clock.systemUTC())) {
                assertEquals(0L, info(storage).getFileCount());

                storage.rebuild();

                assertEquals(3L, info(storage).getFileCount());
                assertEquals(3L, info(storage).getTotalSize());
                assertNotNull(info(storage).getLastRebuild());
            }
        } finally {
            abandoned.close(); // only to stop its thread
        }
    }

    @Test
    void theWalkRestoresDaysFromFileDates() throws Exception {
        TestClock clock = new TestClock(Instant.now(), ZoneOffset.UTC);
        // the start of yesterday: earlier than the root, as in a storage older than its statistics
        Instant start = clock.instant().truncatedTo(ChronoUnit.DAYS).minus(DAY);
        LocalDate day1 = LocalDate.ofInstant(start, ZoneOffset.UTC);
        write(tempDir.resolve("1.dt"), "1", start);
        write(tempDir.resolve("2.dt"), "22", start.plus(Duration.ofHours(5)));
        write(tempDir.resolve("3.dt"), "333", start.plus(DAY.multipliedBy(2)));
        clock.advance(DAY.multipliedBy(3)); // day 5

        try (FileStorage storage = tracked(tempDir, clock)) {
            storage.rebuild();

            List<DayInfo> days = info(storage).getDays(day1, day1.plusDays(2));
            assertEquals(List.of(day1, day1.plusDays(1), day1.plusDays(2)),
                    days.stream().map(DayInfo::date).collect(Collectors.toList()));
            assertEquals(List.of(2L, 0L, 1L), days.stream().map(DayInfo::addedFiles).collect(Collectors.toList()));
            assertEquals(List.of(3L, 0L, 3L), days.stream().map(DayInfo::addedBytes).collect(Collectors.toList()));
            assertTrue(allDays(storage).stream().noneMatch(DayInfo::exact), "restored days are not exact");
            assertEquals(start, info(storage).getCreated());
            assertEquals(3L, info(storage).getFileCount());
            assertEquals(6L, info(storage).getTotalSize());
        }
    }

    @Test
    void theWalkCorrectsTheTotalsAndKeepsTheRemovals() throws Exception {
        TestClock clock = new TestClock(Instant.now(), ZoneOffset.UTC);
        LocalDate day1 = LocalDate.now(clock);
        try (FileStorage storage = tracked(tempDir, clock)) {
            saveAt(storage, 1, "1", clock);
            saveAt(storage, 2, "22", clock);
            clock.advance(DAY);
            storage.delete(1L);
            Files.delete(file(storage, 2));

            storage.rebuild();

            DayInfo today = today(storage);
            assertEquals(LocalDate.now(clock), today.date());
            assertEquals(0L, today.files());
            assertEquals(0L, today.bytes());
            assertEquals(1L, today.removedFiles());
            assertEquals(1L, today.removedBytes());
            // the file deleted behind the storage's back leaves no trace; the one it deleted stays saved and removed
            assertEquals(1L, info(storage).getDays(day1, day1).get(0).addedFiles());
            assertEquals(0L, info(storage).getFileCount());
        }
    }

    /**
     * A save and a replacement during the walk, one of them flushed before the walk ends: the walk measures the
     * replaced version, the counters bring the rest, and nothing is counted twice.
     */
    @Test
    void changesDuringTheWalkAreCountedOnce() throws Exception {
        try (FileStorage storage = tracked(tempDir, Clock.systemUTC())) {
            storage.save(1L, bytes("1"));
            FileStorageInfo info = info(storage);
            LocalDate today = LocalDate.now(ZoneOffset.UTC);

            Instant walkStart = info.beginRebuild();
            storage.save(2L, bytes("22"));
            info.flush();
            storage.save(1L, bytes("333"));
            DayChanges measured = new DayChanges();
            measured.saved(today, 1); // the walk saw the first version of file 1, not file 2
            info.finishRebuild(walkStart, measured, walkStart);

            assertEquals(2L, info.getFileCount());
            assertEquals(5L, info.getTotalSize());
            info.flush();
            FileStorage reader = FileStorageTest.fileStorage(tempDir);
            assertEquals(2L, reader.getStorageInfo().getFileCount());
            assertEquals(5L, reader.getStorageInfo().getTotalSize());
            assertEquals(walkStart, reader.getStorageInfo().getLastRebuild());
        }
    }

    @Test
    void theWalkSkipsDirectoriesOutsideTheLayout() throws Exception {
        try (FileStorage storage = tracked(tempDir, Clock.systemUTC())) {
            storage.save(1L, bytes("1"));
            write(tempDir.resolve("filesizes/123/4.dt"), "a storage nested in the root", Instant.now());
            write(tempDir.resolve("statistics/5.dt"), "not a data file", Instant.now());

            storage.rebuild();

            assertEquals(1L, info(storage).getFileCount());
            List<Long> ids = new ArrayList<>();
            storage.forEachId(ids::add);
            assertEquals(List.of(1L), ids);
        }
    }

    /**
     * Review Focus 1: a clock set wrong or a file copied from another machine.
     */
    @Test
    void aFileFromTheFutureCountsToday() throws Exception {
        TestClock clock = new TestClock(Instant.now(), ZoneOffset.UTC);
        try (FileStorage storage = tracked(tempDir, clock)) {
            storage.save(1L, bytes("1"));
            Files.setLastModifiedTime(file(storage, 1), FileTime.from(clock.instant().plus(DAY)));

            storage.rebuild();

            DayInfo today = today(storage);
            assertEquals(LocalDate.now(clock), today.date());
            assertEquals(1L, today.addedFiles());
            assertEquals(1L, info(storage).getFileCount());
            clock.advance(DAY);
            assertEquals(0L, today(storage).addedFiles(), "counted on the day of the walk, not the next one");
        }
    }

    /**
     * A file system may date a file before the first day a zone has, as near Instant.MIN (not on NTFS, which can't
     * store such a time): the walk counts it now, as a file from the future, instead of failing.
     */
    @Test
    void aFileWithoutADayCountsNow() {
        Instant now = Instant.parse("2026-12-02T10:00:00Z");
        Instant yesterday = now.minus(DAY);

        assertEquals(now, FileStorage.countedAt(Instant.MIN, now, ZoneOffset.UTC));
        assertEquals(now, FileStorage.countedAt(Instant.MAX, now, ZoneOffset.UTC));
        assertEquals(now, FileStorage.countedAt(now.plus(DAY), now, ZoneOffset.UTC));
        assertEquals(yesterday, FileStorage.countedAt(yesterday, now, ZoneOffset.UTC));
    }

    /**
     * Review Focus 2: the file of id -1234 lives in the directory "-12".
     */
    @Test
    void negativeIdsArePartOfTheLayout() throws Exception {
        try (FileStorage storage = tracked(tempDir, Clock.systemUTC())) {
            storage.save(-1234L, bytes("x"));
            info(storage).flush();

            storage.rebuild();

            assertEquals(1L, info(storage).getFileCount());
            List<Long> ids = new ArrayList<>();
            storage.forEachId(ids::add);
            assertEquals(List.of(-1234L), ids);
        }
    }

    /**
     * With directories of one digit the minus of a negative id is a directory of its own.
     */
    @Test
    void theMinusOfANegativeIdIsADirectoryOfTheLayoutToo() throws Exception {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(tempDir.toString());
        storage.setMaxSubdirNameLength(1);
        storage.init();
        storage.save(-5L, bytes("x"));

        storage.rebuild();

        assertTrue(Files.exists(tempDir.resolve("-/5.dt")));
        assertEquals(1L, storage.getStorageInfo().getFileCount());
        List<Long> ids = new ArrayList<>();
        storage.forEachId(ids::add);
        assertEquals(List.of(-5L), ids);
    }

    /**
     * Review Focus 3: a storage of 0.3.0 has info.properties and no statistics/.
     */
    @Test
    void anOldStorageKeepsItsTotalsUntilTheWalk() throws Exception {
        Files.writeString(tempDir.resolve("info.properties"), "size=7\ntotalsize=70\n");
        try (FileStorage storage = tracked(tempDir, Clock.systemUTC())) {
            assertEquals(7L, info(storage).getFileCount());
            assertEquals(70L, info(storage).getTotalSize());

            storage.save(1L, bytes("123"));

            assertEquals(8L, info(storage).getFileCount());
            assertEquals(73L, info(storage).getTotalSize());
            assertEquals(8L, today(storage).files());
            info(storage).flush();
            assertEquals(8L, FileStorageTest.fileStorage(tempDir).getStorageInfo().getFileCount());
        }
    }

    /**
     * Review Focus 4: the storage keeps working after close(); what it counts then stays in memory.
     */
    @Test
    void closeTwiceAndSaveAfterCloseDontFail() throws Exception {
        FileStorage storage = tracked(tempDir, Clock.systemUTC());
        assertTrue(statisticsThreadRuns(tempDir));
        storage.save(1L, bytes("1"));

        storage.close();
        storage.close();
        storage.save(2L, bytes("22"));
        storage.delete(1L);

        assertTrue(storage.isExists(2L));
        assertEquals(1L, info(storage).getFileCount());
        assertEquals(2L, info(storage).getTotalSize());
        waitUntil(() -> !statisticsThreadRuns(tempDir), "the thread ends");
        FileStorage reader = FileStorageTest.fileStorage(tempDir);
        assertEquals(1L, reader.getStorageInfo().getFileCount(), "the flush of close()");
        assertEquals(1L, reader.getStorageInfo().getTotalSize());
    }

    /**
     * Logs one warning: the statistics directory can't be made while a file has its name.
     */
    @Test
    void aFailedFlushKeepsTheChangesForTheNext() throws Exception {
        Path statistics = tempDir.resolve("statistics");
        Files.writeString(statistics, "not a directory");
        try (FileStorage storage = tracked(tempDir, Clock.systemUTC())) {
            storage.save(1L, bytes("123"));

            assertDoesNotThrow(info(storage)::flush);
            assertEquals(1L, info(storage).getFileCount());

            Files.delete(statistics);
            info(storage).flush();

            assertTrue(Files.isDirectory(statistics));
            FileStorage reader = FileStorageTest.fileStorage(tempDir);
            assertEquals(1L, reader.getStorageInfo().getFileCount());
            assertEquals(3L, reader.getStorageInfo().getTotalSize());
        }
    }

    @Test
    void aDamagedHistoryDoesNotBreakInit() throws Exception {
        try (FileStorage first = tracked(tempDir, Clock.systemUTC())) {
            first.save(1L, bytes("1"));
            first.save(2L, bytes("22"));
        }
        Path csv = tempDir.resolve("statistics").resolve(LocalDate.now(ZoneOffset.UTC).getYear() + ".csv");
        assertTrue(Files.exists(csv));
        Files.writeString(csv, "date;garbage\n2026-13-45;x;y\nnot a row at all\n");

        try (FileStorage storage = tracked(tempDir, Clock.systemUTC())) {
            storage.rebuild();

            assertEquals(2L, info(storage).getFileCount());
            assertEquals(3L, info(storage).getTotalSize());
            assertEquals(2L, FileStorageTest.fileStorage(tempDir).getStorageInfo().getFileCount());
        }
    }

    @Test
    void theVolumeIsMeasuredOnFlush() throws Exception {
        try (FileStorage storage = tracked(tempDir, Clock.systemUTC())) {
            assertEquals(-1L, today(storage).volumeTotal());

            info(storage).flush();

            DayInfo today = today(storage);
            assertTrue(today.volumeTotal() > 0, "volumeTotal " + today.volumeTotal());
            assertTrue(today.volumeFree() >= 0, "volumeFree " + today.volumeFree());
        }
    }

    @Test
    void withoutTrackingTheInfoIsReadFromTheDisk() throws Exception {
        try (FileStorage tracked = tracked(tempDir, Clock.systemUTC())) {
            tracked.save(1L, bytes("1"));
            tracked.save(2L, bytes("22"));
            info(tracked).flush();

            FileStorage reader = FileStorageTest.fileStorage(tempDir);
            assertEquals(2L, reader.getStorageInfo().getFileCount());
            assertEquals(3L, reader.getStorageInfo().getTotalSize());
            assertEquals(info(tracked).getCreated(), reader.getStorageInfo().getCreated());

            reader.save(3L, bytes("333"));

            assertEquals(2L, reader.getStorageInfo().getFileCount());
        }
    }
}
