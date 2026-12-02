package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.TestClock;
import com.nanolaba.filestorage.util.DayChanges;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributeView;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.nanolaba.filestorage.TestStreams.bytes;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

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

    /**
     * A storage that counts its changes and walks by itself: at 03:00 UTC and {@code delayAfterInit} after init() if
     * it missed a walk.
     */
    private static FileStorage walking(Path root, Clock clock, Duration delayAfterInit) throws Exception {
        return walking(root, clock, delayAfterInit, Duration.ofHours(1));
    }

    private static FileStorage walking(Path root, Clock clock, Duration delayAfterInit, Duration flushInterval)
            throws Exception {
        FileStorage storage = new FileStorage();
        storage.setRootDirectory(root.toString());
        storage.setTrackStatistics(true);
        storage.setStatisticsFlushInterval(flushInterval);
        storage.setRebuildTime(LocalTime.of(3, 0));
        storage.setRebuildDelayAfterInit(delayAfterInit);
        storage.setStatisticsZone(ZoneOffset.UTC);
        storage.setClock(clock);
        storage.init();
        return storage;
    }

    /**
     * Noon of today in UTC: far from the walk of 03:00.
     */
    private static TestClock noon() {
        return new TestClock(Instant.now().truncatedTo(ChronoUnit.DAYS).plus(Duration.ofHours(12)), ZoneOffset.UTC);
    }

    /**
     * Whether the history reaches back to the day, as after a walk that found a file of that day.
     */
    private static boolean reaches(FileStorage storage, LocalDate day) {
        try {
            return !info(storage).getDays(day, day).isEmpty();
        } catch (StorageException e) {
            throw new IllegalStateException(e);
        }
    }

    /**
     * A storage walked at the clock's time, and an hour later by the clock.
     */
    private Instant walkedAnHourAgo(TestClock clock) throws Exception {
        Instant walked;
        try (FileStorage first = tracked(tempDir, clock)) {
            saveAt(first, 1, "123", clock);
            first.rebuild();
            walked = info(first).getLastRebuild();
        }
        assertNotNull(walked);
        clock.advance(Duration.ofHours(1));
        return walked;
    }

    private static StoredStatistics stored(Instant lastRebuild, boolean damaged) {
        StoredStatistics stored = new StoredStatistics();
        stored.lastRebuild = lastRebuild;
        stored.damaged = damaged;
        stored.infoFiles = 3;
        stored.infoBytes = 30;
        return stored;
    }

    private static boolean statisticsThreadRuns(Path root) {
        return threadRuns("filestorage-statistics " + root.toAbsolutePath().normalize());
    }

    private static boolean walkThreadRuns(Path root) {
        return threadRuns("filestorage-walk " + root.toAbsolutePath().normalize());
    }

    private static boolean threadRuns(String name) {
        return Thread.getAllStackTraces().keySet().stream().anyMatch(t -> t.isAlive() && t.getName().equals(name));
    }

    private static void waitUntil(BooleanSupplier condition, String what) throws InterruptedException {
        waitUntil(condition, what, Duration.ofSeconds(5));
    }

    private static void waitUntil(BooleanSupplier condition, String what, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "timed out waiting until " + what);
            Thread.sleep(10);
        }
    }

    private static long fileCountOnDisk(Path root) {
        try {
            return FileStorageTest.fileStorage(root).getStorageInfo().getFileCount();
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    private static Instant lastRebuildOnDisk(Path root) throws Exception {
        return FileStorageTest.fileStorage(root).getStorageInfo().getLastRebuild();
    }

    private Properties statisticsProperties() throws IOException {
        Properties properties = new Properties();
        try (InputStream in = Files.newInputStream(tempDir.resolve("statistics").resolve("statistics.properties"))) {
            properties.load(in);
        }
        return properties;
    }

    private void writeStatisticsProperties(Properties properties) throws IOException {
        try (OutputStream out = Files.newOutputStream(tempDir.resolve("statistics").resolve("statistics.properties"))) {
            properties.store(out, null);
        }
    }

    /**
     * Records in the statistics on the disk the claim of an automatic walk that another process began at the time.
     */
    private void claimedElsewhere(Instant at) throws IOException {
        Properties properties = statisticsProperties();
        properties.setProperty("walkClaimed", at.toString());
        writeStatisticsProperties(properties);
    }

    private interface Action {
        void run() throws Exception;
    }

    /**
     * Runs the action and returns what the loggers of the classes logged meanwhile, instead of printing it.
     */
    private static List<LogRecord> logged(Action action, Class<?>... types) throws Exception {
        List<LogRecord> records = new CopyOnWriteArrayList<>();
        Handler handler = new Handler() {
            @Override
            public void publish(LogRecord record) {
                records.add(record);
            }

            @Override
            public void flush() {
            }

            @Override
            public void close() {
            }
        };
        List<Logger> loggers = new ArrayList<>();
        List<Boolean> useParentHandlers = new ArrayList<>();
        for (Class<?> type : types) {
            Logger logger = Logger.getLogger(type.getName());
            loggers.add(logger);
            useParentHandlers.add(logger.getUseParentHandlers());
            logger.addHandler(handler);
            logger.setUseParentHandlers(false);
        }
        try {
            action.run();
        } finally {
            for (int i = 0; i < loggers.size(); i++) {
                loggers.get(i).removeHandler(handler);
                loggers.get(i).setUseParentHandlers(useParentHandlers.get(i));
            }
        }
        return records;
    }

    private static List<LogRecord> warnings(List<LogRecord> records, Class<?> type) {
        return records.stream()
                .filter(r -> r.getLevel() == Level.WARNING && r.getLoggerName().equals(type.getName()))
                .collect(Collectors.toList());
    }

    /**
     * A clock that stands at noon of today in UTC and holds a walk at the first file it visits until the test lets it
     * go: a walk under way, at will. Only a reading from inside the visit of a file waits.
     */
    private static final class GateClock extends Clock {

        private final Instant now = noon().instant();
        private final CountDownLatch held = new CountDownLatch(1);
        private final CountDownLatch released = new CountDownLatch(1);

        @Override
        public Instant instant() {
            if (visitingAFile()) {
                held.countDown();
                try {
                    released.await(10, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            return now;
        }

        private static boolean visitingAFile() {
            return StackWalker.getInstance().walk(frames -> frames.anyMatch(frame ->
                    frame.getClassName().startsWith(FileStorage.class.getName())
                            && frame.getMethodName().equals("visitFile")));
        }

        void awaitHeldWalk() throws InterruptedException {
            assertTrue(held.await(5, TimeUnit.SECONDS), "a walk visits a file");
        }

        void release() {
            released.countDown();
        }

        @Override
        public ZoneId getZone() {
            return ZoneOffset.UTC;
        }

        @Override
        public Clock withZone(ZoneId zone) {
            throw new UnsupportedOperationException();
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
     * A file is dated from 1990 to now: a time in the future counts now; an earlier one, as 1970 or 1601 that tools
     * losing dates leave, or a year near Instant.MIN that some file systems store, means no date.
     */
    @Test
    void aVersionIsDatedFrom1990ToNow() {
        Instant now = Instant.parse("2026-12-02T10:00:00Z");
        Instant yesterday = now.minus(DAY);
        Instant from1990 = Instant.parse("1990-01-01T00:00:00Z");
        LocalDate creationDay = LocalDate.of(2026, 11, 1);

        assertEquals(yesterday, FileStorageInfo.countedAt(yesterday, now));
        assertEquals(from1990, FileStorageInfo.countedAt(from1990, now));
        assertNull(FileStorageInfo.countedAt(from1990.minusSeconds(1), now));
        assertNull(FileStorageInfo.countedAt(Instant.EPOCH, now));
        assertNull(FileStorageInfo.countedAt(Instant.MIN, now));
        assertEquals(now, FileStorageInfo.countedAt(now.plus(DAY), now));
        assertEquals(now, FileStorageInfo.countedAt(Instant.MAX, now));

        ZoneId utc = ZoneOffset.UTC;
        assertEquals(LocalDate.of(2026, 12, 1), FileStorageInfo.versionDay(yesterday, now, utc, creationDay));
        assertEquals(LocalDate.of(2026, 12, 2), FileStorageInfo.versionDay(Instant.MAX, now, utc, creationDay));
        assertEquals(creationDay, FileStorageInfo.versionDay(Instant.EPOCH, now, utc, creationDay));
        assertEquals(creationDay, FileStorageInfo.versionDay(Instant.MIN, now, utc, creationDay));
    }

    /**
     * A version without a date is taken away from the day it was counted on, the day of creation, not from 1970: a
     * row before the creation is never written, and the totals would be wrong after a restart.
     */
    @Test
    void deletingAnUndatedFileKeepsTheTotalsAcrossARestart() throws Exception {
        write(tempDir.resolve("1.dt"), "1", Instant.parse("1970-01-01T00:00:00Z"));
        try (FileStorage storage = tracked(tempDir, Clock.systemUTC())) {
            storage.save(2L, bytes("22"));
            storage.rebuild();

            storage.delete(1L);

            assertEquals(1L, info(storage).getFileCount());
            assertEquals(1L, today(storage).files());
        }

        try (FileStorage restarted = tracked(tempDir, Clock.systemUTC())) {
            assertEquals(1L, info(restarted).getFileCount());
            assertEquals(2L, info(restarted).getTotalSize());
        }
        assertTrue(statisticsYears().stream().allMatch(year -> year >= 1990), statisticsYears().toString());
    }

    /**
     * Before the first walk a stored file can be older than the history, as in a storage of 0.3.0: its removal goes
     * on the day of creation, the first day the history keeps.
     */
    @Test
    void deletingAFileOlderThanTheHistoryKeepsTheTotalsAcrossARestart() throws Exception {
        Instant modified = Instant.parse("2010-06-01T00:00:00Z");
        write(tempDir.resolve("1.dt"), "1", modified);
        Files.writeString(tempDir.resolve("info.properties"), "size=1\ntotalsize=1\n");
        int creationYear;
        try (FileStorage storage = tracked(tempDir, Clock.systemUTC())) {
            creationYear = LocalDate.ofInstant(info(storage).getCreated(), ZoneOffset.UTC).getYear();
            assertTrue(creationYear > 2010, "the history begins after the file");

            storage.delete(1L);

            assertEquals(0L, info(storage).getFileCount());
        }

        try (FileStorage restarted = tracked(tempDir, Clock.systemUTC())) {
            assertEquals(0L, info(restarted).getFileCount());
            assertEquals(0L, info(restarted).getTotalSize());
        }
        assertTrue(statisticsYears().stream().allMatch(year -> year >= creationYear), statisticsYears().toString());
    }

    /**
     * The years of the files of the statistics.
     */
    private List<Integer> statisticsYears() throws IOException {
        try (Stream<Path> files = Files.list(tempDir.resolve("statistics"))) {
            return files.map(file -> file.getFileName().toString())
                    .filter(name -> name.matches("\\d{4}\\.csv"))
                    .map(name -> Integer.valueOf(name.substring(0, 4)))
                    .collect(Collectors.toList());
        }
    }

    /**
     * A file without a date counts on the day the storage was created and doesn't move that day back: otherwise the
     * history would stretch over decades or centuries, each year a file of the statistics.
     */
    @Test
    void filesDatedBefore1990CountOnTheDayOfCreation() throws Exception {
        TestClock clock = new TestClock(Instant.now(), ZoneOffset.UTC);
        Instant weekAgo = clock.instant().minus(DAY.multipliedBy(7));
        write(tempDir.resolve("1.dt"), "1", weekAgo);
        write(tempDir.resolve("2.dt"), "22", Instant.parse("1970-01-01T00:00:00Z"));
        // through Java NTFS keeps 1677-09-21 instead, before 1990 all the same
        write(tempDir.resolve("3.dt"), "333", Instant.parse("1601-01-01T00:00:00Z"));

        try (FileStorage storage = tracked(tempDir, clock)) {
            Instant created = info(storage).getCreated();
            LocalDate creationDay = LocalDate.ofInstant(created, ZoneOffset.UTC);

            storage.rebuild();

            assertEquals(weekAgo.isBefore(created) ? weekAgo : created, info(storage).getCreated());
            assertEquals(3L, info(storage).getFileCount());
            assertEquals(6L, info(storage).getTotalSize());
            assertEquals(2L, info(storage).getDays(creationDay, creationDay).get(0).addedFiles());
            LocalDate weekAgoDay = LocalDate.ofInstant(weekAgo, ZoneOffset.UTC);
            assertEquals(1L, info(storage).getDays(weekAgoDay, weekAgoDay).get(0).addedFiles());
        }
        List<Integer> years = statisticsYears();
        assertFalse(years.isEmpty());
        assertTrue(years.stream().allMatch(year -> year >= 1990), years.toString());
    }

    /**
     * A clock that ran into the next year left a file of that year: the walk takes its versions away, and they don't
     * come back with the next start.
     */
    @Test
    void theWalkDropsTheYearOfAClockThatRanAhead() throws Exception {
        TestClock clock = new TestClock(Instant.parse("2028-03-01T12:00:00Z"), ZoneOffset.UTC);
        try (FileStorage ahead = tracked(tempDir, clock)) {
            saveAt(ahead, 1, "1", clock);
        }
        assertTrue(statisticsYears().contains(2028), statisticsYears().toString());
        clock.set(Instant.parse("2027-06-01T12:00:00Z"));
        try (FileStorage storage = tracked(tempDir, clock)) {
            saveAt(storage, 2, "22", clock);
            clock.advance(Duration.ofMinutes(1));

            storage.rebuild();

            assertEquals(2L, info(storage).getFileCount());
        }
        assertFalse(statisticsYears().contains(2028), statisticsYears().toString());

        try (FileStorage restarted = tracked(tempDir, clock)) {
            assertEquals(2L, info(restarted).getFileCount());
            assertEquals(3L, info(restarted).getTotalSize());
        }
    }

    /**
     * A root dated before 1990, as tools that lose dates leave it, doesn't date the history: the storage counts as
     * created now, as without a time of the root.
     */
    @Test
    void aRootDatedBefore1990CountsAsCreatedNow() throws Exception {
        FileTime epoch = FileTime.from(Instant.EPOCH);
        Files.getFileAttributeView(tempDir, BasicFileAttributeView.class).setTimes(epoch, null, epoch);
        assumeTrue(Files.readAttributes(tempDir, BasicFileAttributes.class).creationTime().toInstant()
                .isBefore(FileStorageInfo.DATED_SINCE), "the file system keeps the creation time of a directory");
        TestClock clock = noon();
        Instant start = clock.instant();
        try (FileStorage storage = tracked(tempDir, clock)) {
            assertEquals(start, info(storage).getCreated());
            saveAt(storage, 1, "1", clock);
            clock.advance(Duration.ofMinutes(1));

            storage.rebuild();

            assertEquals(start, info(storage).getCreated());
            assertEquals(1, allDays(storage).size());
            assertEquals(1L, info(storage).getFileCount());
        }
        assertEquals(List.of(LocalDate.ofInstant(start, ZoneOffset.UTC).getYear()), statisticsYears());
    }

    /**
     * Another part of this process holds the file lock of the statistics, as through another path to the root: the
     * JVM refuses a second lock with an unchecked exception, which rebuild() turns into its own; the walk counts
     * nothing then, and the next one counts as usual.
     */
    @Test
    void aRebuildThatCantWriteTheStatisticsThrowsAStorageException() throws Exception {
        try (FileStorage storage = tracked(tempDir, Clock.systemUTC())) {
            storage.save(1L, bytes("1"));
            info(storage).flush();

            try (FileChannel channel = FileChannel.open(tempDir.resolve("statistics").resolve("statistics.lock"),
                    StandardOpenOption.WRITE);
                 FileLock ignored = channel.lock()) {
                assertThrows(StorageException.class, storage::rebuild);
            }
            storage.save(2L, bytes("22"));
            storage.rebuild();

            assertEquals(2L, info(storage).getFileCount());
            assertEquals(3L, info(storage).getTotalSize());
        }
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
     * Counting a change runs after the file is replaced or deleted, so a failure there is logged, not thrown, once for
     * a series of failures. Here the creation of the statistics, edited by hand, is a time no date can hold.
     */
    @Test
    void aFailureToCountDoesNotFailASaveOrADelete() throws Exception {
        try (FileStorage first = tracked(tempDir, Clock.systemUTC())) {
            first.save(1L, bytes("1"));
            first.save(2L, bytes("22"));
        }
        Properties properties = statisticsProperties();
        properties.setProperty("created", Instant.MIN.toString());
        writeStatisticsProperties(properties);

        List<LogRecord> records = logged(() -> {
            try (FileStorage storage = tracked(tempDir, Clock.systemUTC())) {
                storage.save(1L, bytes("333"));
                storage.delete(2L);

                assertEquals(3L, storage.size(1L));
                assertFalse(storage.isExists(2L));
            }
        }, FileStorage.class, FileStorageInfo.class);

        assertEquals(1, warnings(records, FileStorage.class).size(), records.toString());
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

    @Test
    void theNextRebuildIsAtTheConfiguredLocalTime() {
        ZoneId berlin = ZoneId.of("Europe/Berlin");
        LocalTime three = LocalTime.of(3, 0);

        assertEquals(Duration.ofHours(3),
                FileStorageInfo.delayUntil(three, ZonedDateTime.of(2026, 3, 28, 23, 0, 0, 0, berlin)));
        assertEquals(Duration.ofHours(2),
                FileStorageInfo.delayUntil(three, ZonedDateTime.of(2026, 6, 10, 1, 0, 0, 0, berlin)));
        assertEquals(Duration.ofHours(24),
                FileStorageInfo.delayUntil(three, ZonedDateTime.of(2026, 6, 10, 3, 0, 0, 0, berlin)),
                "at 03:00 the walk of today is the one running");
    }

    /**
     * Review Focus 5: a clock change between two walks; the delay runs to 03:00 by the zone, not 24 hours.
     */
    @Test
    void theDelayFollowsTheClockChange() {
        ZoneId berlin = ZoneId.of("Europe/Berlin");
        LocalTime three = LocalTime.of(3, 0);

        assertEquals(Duration.ofHours(14),
                FileStorageInfo.delayUntil(three, ZonedDateTime.of(2026, 3, 28, 12, 0, 0, 0, berlin)),
                "the hour skipped in spring");
        assertEquals(Duration.ofHours(16),
                FileStorageInfo.delayUntil(three, ZonedDateTime.of(2026, 10, 24, 12, 0, 0, 0, berlin)),
                "the hour repeated in autumn");
    }

    @Test
    void aRebuildIsNeededAfterInitWhenTheLastIsMissingOldOrInDoubt() {
        Instant now = Instant.parse("2026-12-02T12:00:00Z");
        Instant twoHoursAgo = now.minus(Duration.ofHours(2));
        long[] info = {3, 30};

        assertTrue(FileStorageInfo.rebuildNeededAfterInit(null, info, now), "no statistics");
        assertTrue(FileStorageInfo.rebuildNeededAfterInit(stored(null, false), info, now), "never walked");
        assertTrue(FileStorageInfo.rebuildNeededAfterInit(stored(now.minus(Duration.ofHours(25)), false), info, now),
                "walked 25 hours ago");
        assertTrue(FileStorageInfo.rebuildNeededAfterInit(stored(twoHoursAgo, true), info, now), "damaged");
        assertTrue(FileStorageInfo.rebuildNeededAfterInit(stored(twoHoursAgo, false), new long[]{5, 30}, now),
                "info.properties written by a version without the statistics");
        assertTrue(FileStorageInfo.rebuildNeededAfterInit(stored(twoHoursAgo, false), new long[]{3, 31}, now),
                "the bytes differ");
        assertTrue(FileStorageInfo.rebuildNeededAfterInit(stored(now.plus(Duration.ofDays(365)), false), info, now),
                "walked by a clock a year ahead");
        assertFalse(FileStorageInfo.rebuildNeededAfterInit(stored(twoHoursAgo, false), info, now));
        assertFalse(FileStorageInfo.rebuildNeededAfterInit(stored(twoHoursAgo, false), null, now),
                "no info.properties to compare");
    }

    @Test
    void automaticRebuildsKeepTwentyHoursApart() {
        Instant now = Instant.parse("2026-12-02T03:00:00Z");

        assertFalse(FileStorageInfo.automaticRebuildAllowed(now.minus(Duration.ofHours(19)), null, now));
        assertTrue(FileStorageInfo.automaticRebuildAllowed(now.minus(Duration.ofHours(20)), null, now));
        assertTrue(FileStorageInfo.automaticRebuildAllowed(null, null, now));
        assertFalse(FileStorageInfo.automaticRebuildAllowed(now.plus(Duration.ofMinutes(5)), null, now),
                "walked by a process with its clock a little ahead");
        assertTrue(FileStorageInfo.automaticRebuildAllowed(now.plus(Duration.ofDays(365)), null, now),
                "dated by a clock a year ahead");
    }

    @Test
    void anAutomaticWalkWaitsForTheClaimOfAnotherForSixHours() {
        Instant now = Instant.parse("2026-12-02T03:00:00Z");
        Instant lastWeek = now.minus(Duration.ofDays(7));

        assertFalse(FileStorageInfo.automaticRebuildAllowed(null, now.minus(Duration.ofHours(5)), now),
                "a walk under way elsewhere");
        assertFalse(FileStorageInfo.automaticRebuildAllowed(lastWeek, now.minus(Duration.ofHours(5)), now));
        assertFalse(FileStorageInfo.automaticRebuildAllowed(lastWeek, now.plus(Duration.ofMinutes(5)), now),
                "claimed by a process with its clock a little ahead");
        assertTrue(FileStorageInfo.automaticRebuildAllowed(lastWeek, now.minus(Duration.ofHours(6)), now),
                "the claim of a walk killed six hours ago has expired");
        assertTrue(FileStorageInfo.automaticRebuildAllowed(null, now.plus(Duration.ofDays(365)), now),
                "claimed by a clock a year ahead");
        assertFalse(FileStorageInfo.automaticRebuildAllowed(now.minus(Duration.ofHours(1)),
                now.minus(Duration.ofHours(10)), now), "an expired claim doesn't lift the gap after a walk");
    }

    @Test
    void aStorageWithoutAHistoryIsWalkedSoonAfterInit() throws Exception {
        TestClock clock = noon();
        Instant modified = clock.instant().minus(DAY.multipliedBy(3));
        LocalDate day1 = LocalDate.ofInstant(modified, ZoneOffset.UTC);
        write(tempDir.resolve("1.dt"), "1", modified);
        write(tempDir.resolve("2.dt"), "22", modified);

        try (FileStorage storage = walking(tempDir, clock, Duration.ZERO)) {
            waitUntil(() -> reaches(storage, day1), "the walk after init() restores " + day1);

            assertNotNull(info(storage).getLastRebuild());
            assertEquals(2L, info(storage).getDays(day1, day1).get(0).addedFiles());
            assertEquals(3L, info(storage).getTotalSize());
        }
    }

    @Test
    void aRecentWalkIsNotRepeated() throws Exception {
        TestClock clock = noon();
        Instant walked = walkedAnHourAgo(clock);

        try (FileStorage storage = walking(tempDir, clock, Duration.ZERO)) {
            Thread.sleep(1000); // the time a walk it should not start would have
            assertEquals(walked, info(storage).getLastRebuild());
        }
        assertEquals(walked, FileStorageTest.fileStorage(tempDir).getStorageInfo().getLastRebuild());
    }

    /**
     * A version without the statistics that goes on writing the root changes info.properties, which asks for a walk;
     * but the walk of an hour ago stands, or every start would walk the tree.
     */
    @Test
    void anOlderWriterDoesNotCauseAWalkOnEveryStart() throws Exception {
        TestClock clock = noon();
        Instant walked = walkedAnHourAgo(clock);
        Files.writeString(tempDir.resolve("info.properties"), "size=5\ntotalsize=50\n");

        try (FileStorage storage = walking(tempDir, clock, Duration.ZERO)) {
            Thread.sleep(1000); // the time the walk asked for would have
            assertEquals(walked, info(storage).getLastRebuild());
        }
        assertEquals(walked, FileStorageTest.fileStorage(tempDir).getStorageInfo().getLastRebuild());
    }

    /**
     * The clock runs, set just before 03:00, so the walk of the schedule comes during the test; the one after init()
     * would come in an hour. The margin leaves a loaded machine time for init(), which schedules the walk.
     */
    @Test
    void theDailyWalkRunsAtTheRebuildTime() throws Exception {
        Duration margin = Duration.ofSeconds(3);
        Instant three = LocalDate.now(ZoneOffset.UTC).atTime(3, 0).toInstant(ZoneOffset.UTC);
        Clock clock = Clock.offset(Clock.systemUTC(), Duration.between(Instant.now(), three.minus(margin)));
        Instant modified = three.minus(DAY.multipliedBy(3));
        LocalDate day1 = LocalDate.ofInstant(modified, ZoneOffset.UTC);
        write(tempDir.resolve("1.dt"), "1", modified);

        try (FileStorage storage = walking(tempDir, clock, Duration.ofHours(1))) {
            waitUntil(() -> reaches(storage, day1), "the walk of 03:00 restores " + day1,
                    margin.plus(Duration.ofSeconds(10)));

            assertNotNull(info(storage).getLastRebuild());
            assertEquals(1L, info(storage).getFileCount());
        }
    }

    @Test
    void closeDropsTheWalksToCome() throws Exception {
        FileStorage storage = walking(tempDir, noon(), Duration.ofMinutes(1));

        assertTrue(walkThreadRuns(tempDir));

        storage.close();

        waitUntil(() -> !statisticsThreadRuns(tempDir) && !walkThreadRuns(tempDir),
                "the threads end, though walks were to come");
        assertNull(FileStorageTest.fileStorage(tempDir).getStorageInfo().getLastRebuild());
    }

    /**
     * close() stops a walk under way at its next file: it returns without waiting out the walk, and the walk writes
     * nothing, neither then nor later.
     */
    @Test
    void closeStopsAWalkUnderWay() throws Exception {
        GateClock clock = new GateClock();
        Instant modified = clock.instant().minus(DAY.multipliedBy(3));
        LocalDate day1 = LocalDate.ofInstant(modified, ZoneOffset.UTC);
        write(tempDir.resolve("1.dt"), "1", modified);
        write(tempDir.resolve("2.dt"), "22", modified);
        FileStorage storage = walking(tempDir, clock, Duration.ZERO);
        Thread closer = new Thread(storage::close, "closer");
        long started;
        try {
            clock.awaitHeldWalk();
            started = System.nanoTime();
            closer.start();
            waitUntil(() -> closer.getState() == Thread.State.TIMED_WAITING, "close() waits for the walk");
        } finally {
            clock.release();
        }
        closer.join(10_000);

        assertFalse(closer.isAlive(), "close() has returned");
        assertTrue(Duration.ofNanos(System.nanoTime() - started).compareTo(Duration.ofSeconds(4)) < 0,
                "close() has not waited out its time limit");
        waitUntil(() -> !walkThreadRuns(tempDir), "the walk thread ends");
        assertFalse(reaches(FileStorageTest.fileStorage(tempDir), day1), "the stopped walk has written nothing");
    }

    /**
     * A redeploy stops the first walk after an upgrade: it is not taken for a walk done, so the next start walks after
     * its delay, and only a finished walk sets the time of the last one.
     */
    @Test
    void aWalkStoppedByCloseIsCaughtUpByTheNextStart() throws Exception {
        GateClock clock = new GateClock();
        Instant modified = clock.instant().minus(DAY.multipliedBy(3));
        LocalDate day1 = LocalDate.ofInstant(modified, ZoneOffset.UTC);
        write(tempDir.resolve("1.dt"), "1", modified);
        write(tempDir.resolve("2.dt"), "22", modified);
        FileStorage storage = walking(tempDir, clock, Duration.ZERO);
        Thread closer = new Thread(storage::close, "closer");
        try {
            clock.awaitHeldWalk();
            assertNull(info(storage).getLastRebuild(), "a walk under way is not a walk done");
            closer.start();
            waitUntil(() -> closer.getState() == Thread.State.TIMED_WAITING, "close() waits for the walk");
        } finally {
            clock.release();
        }
        closer.join(10_000);
        assertFalse(closer.isAlive(), "close() has returned");

        assertNull(lastRebuildOnDisk(tempDir), "the stopped walk is not the last walk");
        assertFalse(statisticsProperties().containsKey("walkClaimed"), "the stopped walk has withdrawn its claim");

        TestClock restart = new TestClock(clock.instant(), ZoneOffset.UTC);
        try (FileStorage restarted = walking(tempDir, restart, Duration.ZERO)) {
            waitUntil(() -> reaches(restarted, day1), "the walk after the restart restores " + day1);

            assertEquals(restart.instant(), info(restarted).getLastRebuild(), "the finished walk is the last one");
            assertEquals(3L, info(restarted).getTotalSize());
        }
        assertEquals(restart.instant(), lastRebuildOnDisk(tempDir));
        assertFalse(statisticsProperties().containsKey("walkClaimed"), "the finished walk has withdrawn its claim");
    }

    /**
     * A walk that fails, as on a directory it can't read, leaves the last walk as it was and withdraws its claim.
     */
    @Test
    void aFailedWalkIsNotTakenForADoneOne() throws Exception {
        CountDownLatch failed = new CountDownLatch(1);
        List<LogRecord> records = logged(() -> {
            try (FileStorageInfo info = new FileStorageInfo(tempDir.toAbsolutePath().normalize(), noon(),
                    ZoneOffset.UTC)) {
                info.startTracking(Duration.ofHours(1), LocalTime.of(3, 0), Duration.ZERO, walked -> {
                    failed.countDown();
                    throw new StorageException("Can't count the files", null);
                });
                assertTrue(failed.await(5, TimeUnit.SECONDS), "the walk after the start fails");

                assertNull(info.getLastRebuild());
            }
        }, FileStorageInfo.class);

        assertNull(lastRebuildOnDisk(tempDir), "the failed walk is not the last walk");
        assertFalse(statisticsProperties().containsKey("walkClaimed"), "the failed walk has withdrawn its claim");
        assertEquals(1, warnings(records, FileStorageInfo.class).size(), records.toString());
    }

    /**
     * Another process has begun an automatic walk an hour ago and is still walking: this one waits for it.
     */
    @Test
    void aFreshClaimOfAnotherProcessHoldsTheWalkBack() throws Exception {
        TestClock clock = noon();
        try (FileStorage first = tracked(tempDir, clock)) {
            saveAt(first, 1, "1", clock);
        }
        Instant claimed = clock.instant().minus(Duration.ofHours(1));
        claimedElsewhere(claimed);

        try (FileStorage storage = walking(tempDir, clock, Duration.ZERO)) {
            Thread.sleep(1000); // the time a walk it should not start would have
            assertNull(info(storage).getLastRebuild());
        }
        assertNull(lastRebuildOnDisk(tempDir));
        assertEquals(claimed.toString(), statisticsProperties().getProperty("walkClaimed"),
                "the claim of the other walk stays");
    }

    /**
     * The claim of a walk whose process was killed six hours ago has expired.
     */
    @Test
    void anOldClaimDoesNotHoldTheWalkBack() throws Exception {
        TestClock clock = noon();
        try (FileStorage first = tracked(tempDir, clock)) {
            saveAt(first, 1, "1", clock);
        }
        claimedElsewhere(clock.instant().minus(Duration.ofHours(6)));

        try (FileStorage storage = walking(tempDir, clock, Duration.ZERO)) {
            waitUntil(() -> {
                try {
                    return info(storage).getLastRebuild() != null;
                } catch (StorageException e) {
                    throw new IllegalStateException(e);
                }
            }, "the walk after init() runs");
        }
        assertEquals(clock.instant(), lastRebuildOnDisk(tempDir));
        assertFalse(statisticsProperties().containsKey("walkClaimed"));
    }

    /**
     * An automatic walk runs on a thread of its own: the changes are flushed while it walks.
     */
    @Test
    void theChangesAreFlushedDuringAnAutomaticWalk() throws Exception {
        GateClock clock = new GateClock();
        Instant modified = clock.instant().minus(DAY.multipliedBy(3));
        LocalDate day1 = LocalDate.ofInstant(modified, ZoneOffset.UTC);
        write(tempDir.resolve("1.dt"), "1", modified);

        try (FileStorage storage = walking(tempDir, clock, Duration.ZERO, Duration.ofMillis(20))) {
            try {
                clock.awaitHeldWalk();
                saveAt(storage, 2, "22", clock);

                waitUntil(() -> fileCountOnDisk(tempDir) == 1, "the save is flushed during the walk");
            } finally {
                clock.release();
            }
            waitUntil(() -> reaches(storage, day1), "the walk ends");
            assertEquals(2L, info(storage).getFileCount());
            assertEquals(3L, info(storage).getTotalSize());
        }
    }

    /**
     * Statistics kept in another zone are read in the new one: a warning says that the past days were counted in the
     * old one. The warning is caught, not printed.
     */
    @Test
    void aChangedZoneIsLogged() throws Exception {
        try (FileStorage first = tracked(tempDir, Clock.systemUTC())) {
            first.save(1L, bytes("1"));
        }
        List<LogRecord> records = logged(() -> {
            FileStorage storage = new FileStorage();
            storage.setRootDirectory(tempDir.toString());
            storage.setTrackStatistics(true);
            storage.setRebuildTime(null);
            storage.setStatisticsZone(ZoneId.of("Europe/Berlin"));
            storage.init();
            storage.close();

            assertEquals(1L, info(storage).getFileCount());
        }, FileStorageInfo.class);
        assertTrue(records.stream().anyMatch(r -> r.getLevel() == Level.WARNING
                        && r.getMessage().contains("zone Z") && r.getMessage().contains("Europe/Berlin")),
                () -> records.stream().map(LogRecord::getMessage).collect(Collectors.toList()).toString());
    }
}
