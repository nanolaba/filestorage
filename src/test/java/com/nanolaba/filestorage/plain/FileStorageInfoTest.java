package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.TestClock;
import com.nanolaba.filestorage.util.DayChanges;
import com.nanolaba.filestorage.util.DayHistory;
import com.nanolaba.filestorage.util.DayRecord;
import com.nanolaba.logging.LogEntry;
import com.nanolaba.logging.MemoryLogger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileTime;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The statistics driven directly, without a {@link FileStorage}: the clock, the measure of the volume, the walk and the
 * wait of {@link FileStorageInfo#close()} are the test's, so nothing waits for the real time but for the threads the
 * test holds.
 */
class FileStorageInfoTest {

    private static final ZoneId UTC = ZoneOffset.UTC;
    private static final FileStorageInfo.VolumeMeter FIXED_VOLUME = directory -> new long[]{1000, 400};

    @TempDir
    Path tempDir;

    private Path root;
    private final TestClock clock = new TestClock(Instant.parse("2026-03-10T12:00:00Z"), UTC);
    private final List<FileStorageInfo> opened = new ArrayList<>();

    @BeforeEach
    void setUp() {
        root = tempDir.toAbsolutePath().normalize();
    }

    @AfterEach
    void closeAll() {
        opened.forEach(FileStorageInfo::close);
    }

    /**
     * Statistics that read the disk on every call.
     */
    private FileStorageInfo untracked() {
        FileStorageInfo info = new FileStorageInfo(root, clock, UTC);
        info.volumeMeter = FIXED_VOLUME;
        return info;
    }

    /**
     * Statistics that count, with no thread that writes or walks before the test asks.
     */
    private FileStorageInfo tracking() {
        return tracking(walked -> true);
    }

    private FileStorageInfo tracking(FileStorageInfo.Rebuilder rebuilder) {
        FileStorageInfo info = untracked();
        info.startTracking(Duration.ofHours(1), null, Duration.ZERO, rebuilder);
        opened.add(info);
        return info;
    }

    /**
     * Statistics whose walk after the start runs at once on the thread of the walks and holds until the test releases
     * it.
     */
    private FileStorageInfo walkingUntilReleased(CountDownLatch walking, CountDownLatch release) {
        FileStorageInfo info = untracked();
        info.startTracking(Duration.ofHours(1), LocalTime.of(3, 0), Duration.ZERO, walked -> {
            walking.countDown();
            try {
                release.await(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return true;
        });
        opened.add(info);
        return info;
    }

    /**
     * The attributes of a stored version.
     */
    private static BasicFileAttributes version(Instant modified, long size) {
        FileTime time = FileTime.from(modified);
        return new BasicFileAttributes() {
            @Override
            public FileTime lastModifiedTime() {
                return time;
            }

            @Override
            public FileTime lastAccessTime() {
                return time;
            }

            @Override
            public FileTime creationTime() {
                return time;
            }

            @Override
            public boolean isRegularFile() {
                return true;
            }

            @Override
            public boolean isDirectory() {
                return false;
            }

            @Override
            public boolean isSymbolicLink() {
                return false;
            }

            @Override
            public boolean isOther() {
                return false;
            }

            @Override
            public long size() {
                return size;
            }

            @Override
            public Object fileKey() {
                return null;
            }
        };
    }

    private Path statistics() {
        return root.resolve("statistics");
    }

    private Path propertiesFile() {
        return statistics().resolve("statistics.properties");
    }

    private Properties properties() {
        Properties properties = new Properties();
        try (InputStream in = Files.newInputStream(propertiesFile())) {
            properties.load(in);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return properties;
    }

    /**
     * Puts a directory where {@code statistics.properties} is: every read of it fails then, on any system.
     */
    private void makePropertiesUnreadable() {
        try {
            Files.deleteIfExists(propertiesFile());
            Files.createDirectories(propertiesFile());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void makePropertiesReadable() throws IOException {
        Files.delete(propertiesFile());
    }

    private static void deleteRecursively(Path path) throws IOException {
        try (Stream<Path> paths = Files.walk(path)) {
            for (Path p : (Iterable<Path>) paths.sorted(Comparator.reverseOrder())::iterator) {
                Files.delete(p);
            }
        }
    }

    private DayInfo day(FileStorageInfo info, LocalDate date) throws StorageException {
        List<DayInfo> days = info.getDays(date, date);
        assertEquals(1, days.size(), days.toString());
        return days.get(0);
    }

    private LocalDate today() {
        return LocalDate.now(clock);
    }

    private interface Action {
        void run() throws Exception;
    }

    /**
     * Runs the action and returns what was logged meanwhile, by any thread, instead of printing it.
     */
    private static List<LogEntry> logged(Action action) throws Exception {
        try (MemoryLogger memory = MemoryLogger.install()) {
            action.run();
            return memory.getEntries();
        }
    }

    private static long count(List<LogEntry> entries, LogEntry.LogEntryLevel level, String part) {
        return entries.stream().filter(e -> e.getLevel() == level && e.getSourceClass() == FileStorageInfo.class
                && e.getFormattedMessage().contains(part)).count();
    }

    private static long count(List<LogEntry> entries, LogEntry.LogEntryLevel level) {
        return entries.stream().filter(e -> e.getLevel() == level && e.getSourceClass() == FileStorageInfo.class)
                .count();
    }

    private static Thread thread(String name) {
        return Thread.getAllStackTraces().keySet().stream().filter(t -> t.isAlive() && t.getName().equals(name))
                .findFirst().orElse(null);
    }

    /**
     * Waits for the thread of the walks, which the test released after close(), so that it writes nothing into the
     * directory the test leaves.
     */
    private void awaitTheEndOfTheWalk() throws InterruptedException {
        Thread walker = thread("filestorage-walk " + root);
        if (walker != null) {
            walker.join(5_000);
        }
    }

    private static void waitUntil(BooleanSupplier condition, String what) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < deadline, "timed out waiting until " + what);
            Thread.sleep(5);
        }
    }

    @Test
    void theStateOfTheStatisticsIsTold() throws Exception {
        FileStorageInfo untracked = untracked();
        assertFalse(untracked.tracking());
        assertEquals(UTC, untracked.getZone());

        FileStorageInfo info = tracking();
        assertTrue(info.tracking());
        assertFalse(info.isClosed());
        info.close();
        assertTrue(info.isClosed());
    }

    @Test
    void untrackedStatisticsWriteNothingOnFlush() {
        untracked().flush();

        assertFalse(Files.exists(statistics()));
    }

    @Test
    void theVolumeIsMeasuredOnTheFirstFlushThenHourlyAndOnANewDay() throws Exception {
        clock.set(Instant.parse("2026-03-01T22:30:00Z"));
        FileStorageInfo info = tracking();
        AtomicInteger measures = new AtomicInteger();
        info.volumeMeter = directory -> {
            int n = measures.incrementAndGet();
            return new long[]{1000L * n, 100L * n};
        };

        info.flush();
        assertEquals(1, measures.get(), "the first flush measures");
        clock.advance(Duration.ofMinutes(59));
        info.flush();
        assertEquals(1, measures.get(), "not again within the hour");
        clock.advance(Duration.ofMinutes(1));
        info.flush();
        assertEquals(2, measures.get(), "an hour after the last measure");
        clock.advance(Duration.ofMinutes(40));
        info.flush();
        assertEquals(3, measures.get(), "on a new day");

        FileStorageInfo onDisk = untracked();
        assertEquals(2000L, day(onDisk, LocalDate.of(2026, 3, 1)).volumeTotal());
        assertEquals(200L, day(onDisk, LocalDate.of(2026, 3, 1)).volumeFree());
        assertEquals(3000L, day(onDisk, LocalDate.of(2026, 3, 2)).volumeTotal());
        assertEquals(300L, day(onDisk, LocalDate.of(2026, 3, 2)).volumeFree());
    }

    @Test
    void theVolumeOfTheRootIsMeasured() throws Exception {
        FileStorageInfo info = tracking();
        info.volumeMeter = new FileStorageInfo(root, clock, UTC).volumeMeter;

        info.flush();

        DayInfo today = day(info, today());
        assertTrue(today.volumeTotal() > 0, "volumeTotal " + today.volumeTotal());
        assertTrue(today.volumeFree() >= 0, "volumeFree " + today.volumeFree());
    }

    /**
     * Neither the lock nor the directory of the statistics is touched when there is nothing to write.
     */
    @Test
    void aFlushWithNothingToWriteLeavesTheFilesAlone() throws Exception {
        FileStorageInfo info = tracking();
        info.flush();
        deleteRecursively(statistics());

        info.flush();

        assertFalse(Files.exists(statistics()));
    }

    @Test
    void aChangeIsWrittenWithoutAMeasureOfTheVolume() throws Exception {
        FileStorageInfo info = tracking();
        AtomicInteger measures = new AtomicInteger();
        info.volumeMeter = directory -> {
            measures.incrementAndGet();
            return new long[]{1000, 400};
        };
        info.flush();
        info.saved(3, null);

        info.flush();

        assertEquals(1, measures.get());
        assertEquals(1L, untracked().getFileCount());
        assertEquals(3L, untracked().getTotalSize());
    }

    @Test
    void aFailedMeasureIsLoggedAndTriedAgainAtTheNextFlush() throws Exception {
        FileStorageInfo info = tracking();
        AtomicReference<Exception> failure = new AtomicReference<>(new IOException("no volume"));
        info.volumeMeter = directory -> {
            Exception e = failure.get();
            if (e instanceof IOException) {
                throw (IOException) e;
            }
            if (e != null) {
                throw (RuntimeException) e;
            }
            return new long[]{1000, 400};
        };

        List<LogEntry> entries = logged(() -> {
            info.flush();
            failure.set(new IllegalStateException("no volume either"));
            info.flush();
        });

        assertEquals(2, count(entries, LogEntry.LogEntryLevel.DEBUG, "Can't measure the volume"), entries.toString());
        assertEquals(-1L, day(info, today()).volumeTotal());
        failure.set(null);
        info.flush();
        assertEquals(1000L, day(info, today()).volumeTotal());
        assertEquals(400L, day(info, today()).volumeFree());
    }

    /**
     * A reader sees the changes a flush has taken and not yet written; the volume is measured while they are under
     * way.
     */
    @Test
    void theChangesUnderWayAreCountedWhileTheyAreWritten() throws Exception {
        FileStorageInfo info = tracking();
        info.saved(5, null);
        long[] during = new long[2];
        info.volumeMeter = directory -> {
            try {
                during[0] = info.getFileCount();
                during[1] = info.getTotalSize();
            } catch (StorageException e) {
                throw new IllegalStateException(e);
            }
            return new long[]{1000, 400};
        };

        info.flush();

        assertArrayEquals(new long[]{1, 5}, during);
        assertEquals(1L, info.getFileCount());
    }

    @Test
    void aChangeDuringAFailedWriteWaitsWithTheOthersForTheNextFlush() throws Exception {
        FileStorageInfo info = tracking();
        info.saved(5, null);
        info.volumeMeter = directory -> {
            info.saved(7, null);
            makePropertiesUnreadable(); // the write can't read what the files hold
            return new long[]{1000, 400};
        };

        List<LogEntry> entries = logged(info::flush);

        assertEquals(1, count(entries, LogEntry.LogEntryLevel.WARN, "Can't write the statistics"), entries.toString());
        assertEquals(2L, info.getFileCount());
        assertEquals(12L, info.getTotalSize());
        makePropertiesReadable();
        info.volumeMeter = FIXED_VOLUME;
        info.flush();
        assertEquals(2L, untracked().getFileCount());
        assertEquals(12L, untracked().getTotalSize());
    }

    @Test
    void aSeriesOfFailedFlushesIsWarnedOnceAndTheNextSeriesAgain() throws Exception {
        FileStorageInfo info = tracking();
        Files.writeString(statistics(), "not a directory");
        info.saved(1, null);

        List<LogEntry> failing = logged(() -> {
            info.flush();
            info.flush();
        });
        Files.delete(statistics());
        List<LogEntry> recovered = logged(info::flush);
        assertEquals(1L, untracked().getFileCount());
        info.saved(1, null);
        makePropertiesUnreadable();
        List<LogEntry> again = logged(info::flush);
        makePropertiesReadable();

        assertEquals(1, count(failing, LogEntry.LogEntryLevel.WARN), failing.toString());
        assertEquals(1, count(failing, LogEntry.LogEntryLevel.WARN, "Can't write the statistics"));
        assertEquals(1, count(failing, LogEntry.LogEntryLevel.DEBUG, "Still can't write the statistics"));
        assertEquals(0, count(recovered, LogEntry.LogEntryLevel.WARN), recovered.toString());
        assertEquals(1, count(again, LogEntry.LogEntryLevel.WARN, "Can't write the statistics"), again.toString());
        assertEquals(0, count(again, LogEntry.LogEntryLevel.DEBUG, "Still can't"));
        assertEquals(2L, info.getFileCount());
    }

    @Test
    void theThreadsAreDaemonsAndCloseStopsThemAtOnceWhenIdle() throws Exception {
        FileStorageInfo info = untracked();
        info.closeWait = Duration.ofSeconds(2);
        info.startTracking(Duration.ofHours(1), LocalTime.of(3, 0), Duration.ofHours(1), walked -> true);
        opened.add(info);
        Thread flusher = thread("filestorage-statistics " + root);
        Thread walker = thread("filestorage-walk " + root);
        assertNotNull(flusher);
        assertNotNull(walker);
        assertTrue(flusher.isDaemon());
        assertTrue(walker.isDaemon());

        List<LogEntry> entries = logged(info::close);

        assertEquals(0, count(entries, LogEntry.LogEntryLevel.INFO), entries.toString());
        assertFalse(Thread.interrupted(), "close() leaves the interrupt of the thread as it was");
        flusher.join(5_000);
        walker.join(5_000);
        assertFalse(flusher.isAlive());
        assertFalse(walker.isAlive());
    }

    @Test
    void closeWaitsForAWalkUnderWay() throws Exception {
        CountDownLatch walking = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        FileStorageInfo info = walkingUntilReleased(walking, release);
        Thread closer = new Thread(info::close, "closer");
        List<LogEntry> entries;
        try {
            assertTrue(walking.await(5, TimeUnit.SECONDS), "the walk after the start runs");
            entries = logged(() -> {
                closer.start();
                waitUntil(() -> closer.getState() == Thread.State.TIMED_WAITING, "close() waits for the walk");
                release.countDown();
                closer.join(5_000);
            });
        } finally {
            release.countDown();
        }

        assertFalse(closer.isAlive(), "close() has returned once the walk ended");
        assertEquals(0, count(entries, LogEntry.LogEntryLevel.INFO), entries.toString());
    }

    @Test
    void closeLeavesAThreadThatIsStillBusyAfterItsWait() throws Exception {
        CountDownLatch walking = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        FileStorageInfo info = walkingUntilReleased(walking, release);
        info.closeWait = Duration.ofMillis(100);
        Thread closer = new Thread(info::close, "closer");
        List<LogEntry> entries;
        try {
            assertTrue(walking.await(5, TimeUnit.SECONDS), "the walk after the start runs");
            entries = logged(() -> {
                closer.start();
                closer.join(5_000);
            });
            assertFalse(closer.isAlive(), "close() has returned while the walk goes on");
        } finally {
            release.countDown();
            awaitTheEndOfTheWalk();
        }

        assertTrue(count(entries, LogEntry.LogEntryLevel.INFO, "is still busy") >= 1, entries.toString());
    }

    /**
     * An interrupted close() stops waiting, still writes what was counted, as the interrupt would make the lock of
     * the file fail, and keeps the interrupt for the caller.
     */
    @Test
    void anInterruptedCloseStillWritesAndKeepsTheInterrupt() throws Exception {
        CountDownLatch walking = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        FileStorageInfo info = walkingUntilReleased(walking, release);
        boolean interrupted;
        try {
            assertTrue(walking.await(5, TimeUnit.SECONDS), "the walk after the start runs");
            info.saved(4, null);
            Thread.currentThread().interrupt();
            info.close();
        } finally {
            interrupted = Thread.interrupted();
            release.countDown();
            awaitTheEndOfTheWalk();
        }

        assertTrue(interrupted, "the interrupt is kept");
        assertEquals(1L, untracked().getFileCount());
        assertEquals(4L, untracked().getTotalSize());
    }

    @Test
    void theDailyWalkRunsAtItsTimeAndSchedulesTheNext() throws Exception {
        clock.set(Instant.parse("2026-03-10T02:59:59.950Z"));
        CountDownLatch twice = new CountDownLatch(2);
        FileStorageInfo info = untracked();
        info.startTracking(Duration.ofHours(1), LocalTime.of(3, 0), Duration.ofHours(1), walked -> {
            twice.countDown();
            return true;
        });
        opened.add(info);

        assertTrue(twice.await(5, TimeUnit.SECONDS), "the walk of 03:00 runs, then the next one");
    }

    @Test
    void anAutomaticWalkClaimsTheRootWhileItWalks() throws Exception {
        AtomicReference<String> claimed = new AtomicReference<>();
        AtomicReference<FileStorageInfo> walkedInfo = new AtomicReference<>();
        FileStorageInfo info = tracking(walked -> {
            walkedInfo.set(walked);
            claimed.set(properties().getProperty("walkClaimed"));
            return true;
        });

        List<LogEntry> entries = logged(info::automaticRebuild);

        assertSame(info, walkedInfo.get());
        assertEquals(clock.instant().toString(), claimed.get());
        assertFalse(properties().containsKey("walkClaimed"), "the claim is withdrawn after the walk");
        assertEquals(0, count(entries, LogEntry.LogEntryLevel.WARN), entries.toString());
        assertEquals(0, count(entries, LogEntry.LogEntryLevel.DEBUG, "Another walk"), entries.toString());
    }

    @Test
    void aWalkSkippedForAnotherIsLogged() throws Exception {
        FileStorageInfo info = tracking(walked -> false);

        List<LogEntry> entries = logged(info::automaticRebuild);

        assertEquals(1, count(entries, LogEntry.LogEntryLevel.DEBUG, "Another walk of the storage"), entries.toString());
        assertFalse(properties().containsKey("walkClaimed"));
    }

    @Test
    void noAutomaticWalkRunsSoonAfterTheLastWalk() throws Exception {
        AtomicInteger walks = new AtomicInteger();
        FileStorageInfo info = tracking(walked -> walks.incrementAndGet() > 0);
        info.finishRebuild(info.beginRebuild(), new DayChanges(), null);
        clock.advance(Duration.ofHours(1));

        List<LogEntry> entries = logged(info::automaticRebuild);

        assertEquals(0, walks.get());
        assertEquals(0, count(entries, LogEntry.LogEntryLevel.WARN), entries.toString());
    }

    @Test
    void noAutomaticWalkRunsAfterClose() throws Exception {
        AtomicInteger walks = new AtomicInteger();
        FileStorageInfo info = tracking(walked -> walks.incrementAndGet() > 0);
        info.close();

        info.automaticRebuild();

        assertEquals(0, walks.get());
        assertFalse(properties().containsKey("walkClaimed"));
    }

    /**
     * Once the claim of this walk expired, another process may have claimed the root: its claim stays.
     */
    @Test
    void theClaimOfAnotherWalkIsNotWithdrawn() throws Exception {
        Instant other = clock.instant().plus(Duration.ofHours(7));
        FileStorageInfo info = tracking(walked -> {
            StatisticsFiles files = new StatisticsFiles(root);
            try {
                files.locked(() -> {
                    StoredStatistics stored = files.read(UTC);
                    stored.walkClaimed = other;
                    files.write(stored, Set.of(2026), today());
                    return null;
                });
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return true;
        });

        info.automaticRebuild();

        assertEquals(other.toString(), properties().getProperty("walkClaimed"));
    }

    @Test
    void aClaimThatCantBeWithdrawnIsLogged() throws Exception {
        FileStorageInfo info = tracking(walked -> {
            makePropertiesUnreadable();
            return true;
        });

        List<LogEntry> entries = logged(info::automaticRebuild);
        makePropertiesReadable();

        assertEquals(1, count(entries, LogEntry.LogEntryLevel.WARN), entries.toString());
        assertEquals(1, count(entries, LogEntry.LogEntryLevel.WARN, "Can't withdraw the claim"));
    }

    @Test
    void aRootThatCantBeClaimedIsNotWalked() throws Exception {
        AtomicInteger walks = new AtomicInteger();
        FileStorageInfo info = tracking(walked -> walks.incrementAndGet() > 0);
        makePropertiesUnreadable();

        List<LogEntry> entries = logged(info::automaticRebuild);
        makePropertiesReadable();

        assertEquals(0, walks.get());
        assertEquals(1, count(entries, LogEntry.LogEntryLevel.WARN), entries.toString());
        assertEquals(1, count(entries, LogEntry.LogEntryLevel.WARN, "The automatic walk of the storage"));
    }

    @Test
    void aWalkThatFailsUncheckedIsLoggedAndWithdrawsItsClaim() throws Exception {
        FileStorageInfo info = tracking(walked -> {
            throw new IllegalStateException("can't walk");
        });

        List<LogEntry> entries = logged(info::automaticRebuild);

        assertEquals(1, count(entries, LogEntry.LogEntryLevel.WARN, "The automatic walk of the storage"),
                entries.toString());
        assertFalse(properties().containsKey("walkClaimed"));
    }

    @Test
    void aWalkIsMissedOnlyAfterMoreThanADay() {
        Instant now = Instant.parse("2026-12-02T12:00:00Z");
        StoredStatistics stored = new StoredStatistics();
        stored.lastRebuild = now.minus(Duration.ofDays(1));

        assertFalse(FileStorageInfo.rebuildNeededAfterInit(stored, null, now));
        stored.lastRebuild = now.minus(Duration.ofDays(1)).minusNanos(1);
        assertTrue(FileStorageInfo.rebuildNeededAfterInit(stored, null, now));
    }

    @Test
    void unreadableInfoPropertiesAreLoggedAndIgnored() throws Exception {
        Files.createDirectory(root.resolve("info.properties"));

        FileStorageInfo[] info = new FileStorageInfo[1];
        List<LogEntry> entries = logged(() -> info[0] = tracking());
        Files.delete(root.resolve("info.properties"));

        assertEquals(1, count(entries, LogEntry.LogEntryLevel.DEBUG, "Can't read info.properties"), entries.toString());
        assertEquals(0L, info[0].getFileCount());
    }

    @Test
    void unreadableStatisticsAreLoggedAndCountedFromTheTotalsOfInfoProperties() throws Exception {
        makePropertiesUnreadable();
        Files.writeString(root.resolve("info.properties"), "size=4\ntotalsize=40\n");

        FileStorageInfo[] info = new FileStorageInfo[1];
        List<LogEntry> entries = logged(() -> info[0] = tracking());
        makePropertiesReadable();

        assertEquals(1, count(entries, LogEntry.LogEntryLevel.WARN), entries.toString());
        assertEquals(1, count(entries, LogEntry.LogEntryLevel.WARN, "Can't read the statistics"));
        assertEquals(4L, info[0].getFileCount());
        assertEquals(40L, info[0].getTotalSize());
    }

    @Test
    void unreadableStatisticsFailTheReadsOfAnUntrackedInstance() {
        makePropertiesUnreadable();

        assertThrows(StorageException.class, () -> untracked().getFileCount());
    }

    private List<LogEntry> startedWithZone(String zone) throws Exception {
        Files.createDirectories(statistics());
        Files.writeString(propertiesFile(), "created=2026-03-01T00\\:00\\:00Z\n" + (zone == null ? "" : "zone=" + zone + "\n"));
        return logged(this::tracking);
    }

    @Test
    void theSameZoneUnderAnotherNameIsNoChange() throws Exception {
        List<LogEntry> entries = startedWithZone("UTC");

        assertEquals(0, count(entries, LogEntry.LogEntryLevel.WARN), entries.toString());
    }

    @Test
    void statisticsThatRecordNoZoneAreReadWithoutAWarning() throws Exception {
        List<LogEntry> entries = startedWithZone(null);

        assertEquals(0, count(entries, LogEntry.LogEntryLevel.WARN), entries.toString());
    }

    @Test
    void aZoneThisJavaDoesNotKnowIsAnotherZone() throws Exception {
        List<LogEntry> entries = startedWithZone("Mars/Olympus_Mons");

        assertEquals(1, count(entries, LogEntry.LogEntryLevel.WARN, "Mars/Olympus_Mons"), entries.toString());
    }

    @Test
    void aNewHistoryBeginsWhenTheRootWasCreated() throws Exception {
        Instant rootCreated = Files.readAttributes(root, BasicFileAttributes.class).creationTime().toInstant();
        clock.set(rootCreated.plus(Duration.ofDays(1)));

        assertEquals(rootCreated, tracking().getCreated());
    }

    /**
     * Another instance, which began later and keeps no start of the tracking, writes first: what it wrote counts, but
     * the creation and the start of the tracking are the earlier ones of this instance.
     */
    @Test
    void whatAnotherInstanceWroteIsAddedToWithTheEarlierCreation() throws Exception {
        Instant start = Instant.parse("2020-01-01T00:00:00Z");
        clock.set(start);
        FileStorageInfo info = tracking();
        info.saved(1, null);
        StoredStatistics other = new StoredStatistics();
        other.generation = -1;
        other.history = new DayHistory(Instant.parse("2020-01-05T00:00:00Z"), null, UTC);
        other.history.put(LocalDate.of(2020, 1, 5), new DayRecord(2, 20, 0, 0, 0, 0, -1, -1));
        new StatisticsFiles(root).write(other, Set.of(2020), LocalDate.of(2020, 1, 5));
        clock.set(Instant.parse("2020-01-05T12:00:00Z"));

        info.flush();

        assertEquals(start, info.getCreated());
        assertEquals(3L, info.getFileCount());
        assertEquals(21L, info.getTotalSize());
        assertEquals(start.toString(), properties().getProperty("created"));
        assertEquals(start.toString(), properties().getProperty("trackingSince"));
        assertEquals(3L, untracked().getFileCount());
    }

    @Test
    void statisticsDeletedBehindTheBackAreWrittenAgainFromMemory() throws Exception {
        FileStorageInfo info = tracking();
        info.saved(1, null);
        info.flush();
        Files.delete(propertiesFile());
        info.saved(2, null);

        info.flush();

        assertEquals(2L, untracked().getFileCount());
        assertEquals(3L, untracked().getTotalSize());
    }

    /**
     * Statistics written by a walk without tracking have no start of the tracking: it begins with this instance, and
     * the days, the opening balance and the creation stay.
     */
    @Test
    void statisticsWithoutAStartOfTheTrackingAreTakenOver() throws Exception {
        StoredStatistics walked = new StoredStatistics();
        walked.generation = -1;
        walked.history = new DayHistory(Instant.parse("2026-03-01T00:00:00Z"), null, UTC);
        walked.history.setOpening(5, 50);
        walked.history.put(LocalDate.of(2026, 3, 2), new DayRecord(2, 20, 0, 0, 0, 0, -1, -1));
        new StatisticsFiles(root).write(walked, Set.of(2026), LocalDate.of(2026, 3, 9));

        FileStorageInfo info = tracking();

        assertEquals(7L, info.getFileCount());
        assertEquals(70L, info.getTotalSize());
        assertEquals(Instant.parse("2026-03-01T00:00:00Z"), info.getCreated());
        assertEquals(2L, day(info, LocalDate.of(2026, 3, 2)).addedFiles());
        assertFalse(day(info, today()).exact(), "the day the tracking began");
        clock.advance(Duration.ofDays(1));
        assertTrue(day(info, today()).exact(), "the next day");
        info.flush();
        assertEquals(clock.instant().minus(Duration.ofDays(1)).toString(), properties().getProperty("trackingSince"));
    }

    /**
     * A version of the last day of a year deleted on the first day of the next: the flush rewrites the file of the
     * old year too.
     */
    @Test
    void aFlushRewritesTheYearsOfItsChanges() throws Exception {
        clock.set(Instant.parse("2025-12-31T12:00:00Z"));
        FileStorageInfo info = tracking();
        info.saved(1, null);
        info.flush();
        clock.set(Instant.parse("2026-01-01T12:00:00Z"));
        info.deleted(version(Instant.parse("2025-12-31T12:00:00Z"), 1));

        info.flush();

        assertEquals(0L, untracked().getFileCount());
        assertEquals(1L, day(untracked(), LocalDate.of(2025, 12, 31)).addedFiles());
        assertEquals(1L, day(untracked(), LocalDate.of(2026, 1, 1)).removedFiles());
    }

    /**
     * The walk rewrites every year from the first day of the history to today: here a file of 2024 deleted behind the
     * back of the storage.
     */
    @Test
    void aWalkRewritesEveryYear() throws Exception {
        clock.set(Instant.parse("2024-06-01T12:00:00Z"));
        FileStorageInfo info = tracking();
        info.saved(1, null);
        info.flush();
        clock.set(Instant.parse("2026-03-10T12:00:00Z"));
        info.saved(2, null);
        info.flush();
        Instant walkStart = info.beginRebuild();
        DayChanges measured = new DayChanges();
        measured.saved(today(), 2);

        info.finishRebuild(walkStart, measured, walkStart);

        assertTrue(Files.exists(statistics().resolve("2025.csv")), "the year between");
        FileStorageInfo onDisk = untracked();
        assertEquals(1L, onDisk.getFileCount());
        assertEquals(2L, onDisk.getTotalSize());
        assertEquals(walkStart, onDisk.getLastRebuild());
        assertEquals(0L, day(onDisk, LocalDate.of(2024, 6, 1)).addedFiles());
    }

    /**
     * The walk also rewrites a year of rows before the creation, as another writer may leave them.
     */
    @Test
    void aWalkRewritesTheRowsBeforeTheCreation() throws Exception {
        StoredStatistics written = new StoredStatistics();
        written.generation = -1;
        written.trackingSince = Instant.parse("2026-03-01T00:00:00Z");
        written.history = new DayHistory(Instant.parse("2025-06-01T00:00:00Z"), null, UTC);
        new StatisticsFiles(root).write(written, Set.of(2025, 2026), today());
        Files.writeString(statistics().resolve("2024.csv"), StatisticsFiles.HEADER + "\n"
                + "2024-12-31;1;10;0;0;1;10;-1;-1;false;1;10;0;0\n");
        FileStorageInfo info = tracking();
        assertEquals(1L, info.getFileCount());

        info.finishRebuild(info.beginRebuild(), new DayChanges(), null);

        assertEquals(0L, untracked().getFileCount());
        assertEquals(0L, untracked().getTotalSize());
    }

    @Test
    void aWalkOfAnEmptyStorageWritesTheStatistics() throws Exception {
        FileStorageInfo info = tracking();

        info.finishRebuild(info.beginRebuild(), new DayChanges(), null);

        assertEquals(0L, untracked().getFileCount());
        assertTrue(Files.exists(statistics().resolve("2026.csv")));
    }

    @Test
    void aWalkDeletesTheTemporaryFilesOfTheStatistics() throws Exception {
        FileStorageInfo info = tracking();
        Files.createDirectories(statistics());
        Path abandoned = statistics().resolve("2026.csv.1a.tmp");
        Files.writeString(abandoned, "x");

        info.finishRebuild(info.beginRebuild(), new DayChanges(), null);

        assertFalse(Files.exists(abandoned));
    }

    /**
     * A delete during the walk takes away a version the walk may have counted.
     */
    @Test
    void aDeleteDuringTheWalkIsCountedOnce() throws Exception {
        FileStorageInfo info = tracking();
        Instant walkStart = info.beginRebuild();
        info.deleted(version(clock.instant(), 3));
        DayChanges measured = new DayChanges();
        measured.saved(today(), 3); // the walk has seen the file before it was deleted

        info.finishRebuild(walkStart, measured, walkStart);

        assertEquals(0L, info.getFileCount());
        assertEquals(0L, info.getTotalSize());
        assertEquals(1L, day(info, today()).removedFiles());
    }

    /**
     * A clock that ran ahead left a removal in 2028; the walk of 2027 drops it, so it doesn't show when 2028 comes.
     */
    @Test
    void aWalkDropsTheDaysAfterToday() throws Exception {
        clock.set(Instant.parse("2028-03-01T12:00:00Z"));
        FileStorageInfo ahead = tracking();
        ahead.saved(1, null);
        ahead.deleted(version(clock.instant(), 1));
        ahead.close();
        clock.set(Instant.parse("2027-06-01T12:00:00Z"));
        FileStorageInfo info = tracking();

        info.finishRebuild(info.beginRebuild(), new DayChanges(), null);
        clock.set(Instant.parse("2028-03-01T13:00:00Z"));

        assertEquals(0L, day(info, LocalDate.of(2028, 3, 1)).removedFiles());
    }

    /**
     * A walk without tracking keeps the removals the files hold.
     */
    @Test
    void aWalkWithoutTrackingKeepsTheRemovals() throws Exception {
        FileStorageInfo tracked = tracking();
        tracked.saved(1, null);
        clock.advance(Duration.ofDays(1));
        tracked.deleted(version(clock.instant().minus(Duration.ofDays(1)), 1));
        tracked.close();
        FileStorageInfo untracked = untracked();

        untracked.finishRebuild(untracked.beginRebuild(), new DayChanges(), null);

        assertEquals(1L, day(untracked(), today()).removedFiles());
        assertEquals(0L, untracked().getFileCount());
    }
}
