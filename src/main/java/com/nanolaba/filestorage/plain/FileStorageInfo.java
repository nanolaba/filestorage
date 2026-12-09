package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.DayInfo;
import com.nanolaba.filestorage.IStorageInfo;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.util.DayChanges;
import com.nanolaba.filestorage.util.DayHistory;
import com.nanolaba.logging.LOG;

import java.io.IOException;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.BasicFileAttributes;
import java.time.Clock;
import java.time.DateTimeException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * The statistics of a {@link FileStorage}: how many files it holds, how big they are and how that changed day by
 * day. They are kept in {@code <root>/statistics/} (see {@link StatisticsFiles}), the totals also in
 * {@code <root>/info.properties}, which versions without the history read.
 * <p>
 * Without tracking every method reads what is on the disk, as a tracking instance or an explicit
 * {@link FileStorage#rebuild()} wrote it. With tracking a save or a delete only changes counters in memory; a daemon
 * thread adds them to the files every flush interval under the lock of the statistics, which every instance and
 * process writing the root takes, so their changes add up. The methods of {@link IStorageInfo} include the changes
 * not yet written. A walk of the tree replaces the counts of the stored versions with what it measured plus what
 * changed while it walked, and keeps the removals, which it can't see. With a {@link FileStorage#setRebuildTime time of
 * the walk} a second daemon thread walks the storage every day at that time and soon after the start if a walk was
 * missed; the flushes go on meanwhile.
 */
public class FileStorageInfo implements IStorageInfo, AutoCloseable {

    /** The key of the number of files in {@code info.properties}. */
    public static final String PROPERTY_FILE_COUNT = "size";
    /** The key of the total size of the files in {@code info.properties}, in bytes. */
    public static final String PROPERTY_TOTAL_SIZE = "totalsize";
    /**
     * The key of the time of the last write in {@code info.properties}, as {@code dd.MM.yyyy HH:mm:ss} in the zone of
     * the statistics.
     */
    public static final String PROPERTY_LAST_UPDATE = "lastUpdate";

    private static final Duration VOLUME_INTERVAL = Duration.ofHours(1);

    /**
     * A version modified earlier has no date for the statistics: tools that lose dates leave 1970 or, on Windows,
     * 1601, and some file systems store years near {@link Instant#MIN}. Counted on such a day, a version would
     * stretch the history, a file of the statistics a year, back over decades or millions of years.
     */
    static final Instant DATED_SINCE = Instant.parse("1990-01-01T00:00:00Z");

    /**
     * How long {@link #close()} waits for a job the thread is running.
     */
    private static final Duration CLOSE_WAIT = Duration.ofSeconds(5);

    /**
     * How old the last walk may be when the tracking starts before it counts as missed.
     */
    private static final Duration REBUILD_MISSED = Duration.ofDays(1);

    /**
     * The least time between two automatic walks of a root: less than a day, so the walk of the schedule doesn't skip
     * itself when it comes a little early.
     */
    private static final Duration REBUILD_GAP = Duration.ofHours(20);

    /**
     * How long the claim of an automatic walk holds back the automatic walks of other instances and processes: a
     * claim older than that is of a walk whose process died, as one killed or out of memory, and is ignored.
     */
    private static final Duration CLAIM_EXPIRY = Duration.ofHours(6);

    /**
     * The walk of the storage, for the walks the statistics schedule.
     */
    interface Rebuilder {
        /**
         * Walks the storage for the statistics {@code info}, unless another walk of the root is running in this
         * process; returns whether it walked.
         */
        boolean rebuildUnlessWalking(FileStorageInfo info) throws StorageException;
    }

    /**
     * Measures the volume of a root: its total and usable space in bytes. The tests replace it, as no real volume
     * fails or changes on demand.
     */
    interface VolumeMeter {
        long[] measure(Path root) throws IOException;
    }

    // How the volume is measured, and how long close() waits for the threads: replaced by the tests.
    volatile VolumeMeter volumeMeter = directory -> {
        FileStore store = Files.getFileStore(directory);
        return new long[]{store.getTotalSpace(), store.getUsableSpace()};
    };
    volatile Duration closeWait = CLOSE_WAIT;

    private final Path root;
    private final Clock clock;
    private final ZoneId zone;
    private final StatisticsFiles files;

    /**
     * Saves and deletes wait for this lock, so it is held only to change or copy the counters, never for I/O. It is
     * taken last: under an id lock or the lock of the statistics, never the other way round.
     */
    private final Object counters = new Object();
    // Guarded by counters. The changes not yet written, those a write has taken and not finished, and the changes
    // since the walk began, while one runs.
    private DayChanges pending = new DayChanges();
    private DayChanges inFlight;
    private DayChanges sinceWalk;
    // Guarded by counters. What this instance knows the files to hold: read at the start, then what it wrote or, when
    // another instance wrote, read again. Replaced, never changed, so a reader uses it outside the lock; after the
    // start it is replaced only under the lock of the statistics too.
    private StoredStatistics stored;

    private volatile boolean tracking;
    private volatile Instant lastVolume;
    private volatile boolean flushFailing;
    // The thread of the flushes and, with a time of the walk, the thread of the automatic walks.
    private volatile ScheduledThreadPoolExecutor executor;
    private volatile ScheduledThreadPoolExecutor walker;
    private final AtomicBoolean closed = new AtomicBoolean();
    // How the statistics walk the storage by themselves.
    private volatile Rebuilder rebuilder;

    /**
     * The statistics without tracking: read from the disk on every call. Does no I/O itself.
     */
    FileStorageInfo(Path root, Clock clock, ZoneId zone) {
        this.root = root;
        this.clock = clock;
        this.zone = zone;
        this.files = new StatisticsFiles(root);
    }

    /**
     * Starts counting the changes: reads the statistics, or begins new ones in memory, and starts the thread that
     * writes them every {@code flushInterval}, the first time one interval from now. With a {@code rebuildTime} a
     * second thread walks the storage with {@code rebuilder} every day at that time of the zone and, if
     * {@link #rebuildNeededAfterInit it missed a walk}, {@code rebuildDelayAfterInit} from now; see
     * {@link #automaticRebuild()}. Writes nothing itself; a failure to read is logged and the changes are counted
     * from zero, or from the totals of {@code info.properties}.
     */
    void startTracking(Duration flushInterval, LocalTime rebuildTime, Duration rebuildDelayAfterInit,
                       Rebuilder rebuilder) {
        this.rebuilder = rebuilder;
        Instant now = clock.instant();
        long[] infoProperties = infoPropertiesOrNull();
        StoredStatistics read = null;
        try {
            read = files.read(zone);
        } catch (IOException | RuntimeException e) {
            LOG.warn(e, "Can't read the statistics of the storage in {}; the changes are counted from now on", root);
        }
        boolean rebuildNeeded = rebuildNeededAfterInit(read, infoProperties, now);
        if (read != null) {
            warnIfAnotherZone(read.zone);
        }
        StoredStatistics loaded = read != null ? withTracking(read, now) : fresh(now, infoProperties);
        synchronized (counters) {
            stored = loaded;
        }
        tracking = true;
        ScheduledThreadPoolExecutor flusher = daemonScheduler("filestorage-statistics " + root);
        long interval = flushInterval.toNanos();
        flusher.scheduleWithFixedDelay(this::flush, interval, interval, TimeUnit.NANOSECONDS);
        executor = flusher;
        if (rebuildTime != null) {
            // A thread of their own: the flushes go on while a walk takes its time.
            ScheduledThreadPoolExecutor walks = daemonScheduler("filestorage-walk " + root);
            if (rebuildNeeded) {
                walks.schedule(this::automaticRebuild, rebuildDelayAfterInit.toNanos(), TimeUnit.NANOSECONDS);
            }
            scheduleDailyRebuild(walks, rebuildTime);
            walker = walks;
        }
    }

    /**
     * A scheduler with one daemon thread, which drops the jobs still to come when it is shut down.
     */
    private static ScheduledThreadPoolExecutor daemonScheduler(String threadName) {
        ScheduledThreadPoolExecutor scheduler = new ScheduledThreadPoolExecutor(1, task -> {
            Thread thread = new Thread(task, threadName);
            thread.setDaemon(true);
            return thread;
        });
        scheduler.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
        return scheduler;
    }

    boolean tracking() {
        return tracking;
    }

    /**
     * Whether {@link #close()} was called: an automatic walk under way stops then.
     */
    boolean isClosed() {
        return closed.get();
    }

    /**
     * How long from {@code now} until the next {@code time} of day in its zone: later today, else tomorrow. Across a
     * change of the clock that is an hour less or more than a day. A time the clock skips is taken as the moment after
     * the gap, a time it repeats as its first occurrence.
     */
    static Duration delayUntil(LocalTime time, ZonedDateTime now) {
        ZonedDateTime next = ZonedDateTime.of(now.toLocalDate(), time, now.getZone());
        if (!next.isAfter(now)) {
            next = ZonedDateTime.of(now.toLocalDate().plusDays(1), time, now.getZone());
        }
        return Duration.between(now, next);
    }

    /**
     * Whether a storage that starts tracking has missed a walk: it has no statistics or never finished a walk, its
     * last finished walk is more than a day away (a walk dated ahead was dated by a clock set wrong), something in the
     * files was not understood, or {@code info.properties} holds other totals than the statistics last wrote there,
     * so a version without them has written the root since. A walk under way elsewhere is not seen here: the walk
     * after the start then gives way to it, see {@link #automaticRebuildAllowed}.
     */
    static boolean rebuildNeededAfterInit(StoredStatistics stored, long[] infoProperties, Instant now) {
        if (stored == null || stored.lastRebuild == null || stored.damaged
                || Duration.between(stored.lastRebuild, now).abs().compareTo(REBUILD_MISSED) > 0) {
            return true;
        }
        return infoProperties != null
                && (infoProperties[0] != stored.infoFiles || infoProperties[1] != stored.infoBytes);
    }

    /**
     * Whether an automatic walk may run, the last finished walk of the root having begun at {@code lastRebuild} and
     * the last automatic one having claimed the root at {@code walkClaimed}: if the walk is {@link #REBUILD_GAP} away
     * and the claim {@link #CLAIM_EXPIRY} away, or there is none. A time that far ahead was dated by a clock set wrong.
     */
    static boolean automaticRebuildAllowed(Instant lastRebuild, Instant walkClaimed, Instant now) {
        return !within(lastRebuild, REBUILD_GAP, now) && !within(walkClaimed, CLAIM_EXPIRY, now);
    }

    private static boolean within(Instant time, Duration span, Instant now) {
        return time != null && Duration.between(time, now).abs().compareTo(span) < 0;
    }

    /**
     * Schedules the walk of the next {@code time} of day; once that has run, it schedules the next one.
     */
    private void scheduleDailyRebuild(ScheduledThreadPoolExecutor scheduler, LocalTime time) {
        Duration delay = delayUntil(time, ZonedDateTime.ofInstant(clock.instant(), zone));
        try {
            scheduler.schedule(() -> {
                try {
                    automaticRebuild();
                } finally {
                    scheduleDailyRebuild(scheduler, time);
                }
            }, delay.toNanos(), TimeUnit.NANOSECONDS);
        } catch (RejectedExecutionException e) {
            // closed: no more walks
        }
    }

    /**
     * A walk of the schedule or after the start, run by the thread of the walks. At most one runs in
     * {@link #REBUILD_GAP} for a root, whichever instance or process runs it: under the lock of the statistics it
     * reads when the last finished walk began and whether another automatic walk has claimed the root; if it may run,
     * it records its own claim before it walks, so the others skip theirs, and withdraws it when the walk ends. A
     * walk that is stopped or fails thus leaves the last walk as it was, and the next start catches up. The walk
     * itself is skipped if another walk of the root runs in this process, and stops without writing its counts once
     * these statistics are closed. Never throws: a failure is logged.
     */
    void automaticRebuild() {
        if (closed.get()) {
            return;
        }
        Instant claim = null;
        try {
            claim = claimRebuild();
            if (claim != null && !rebuilder.rebuildUnlessWalking(this)) {
                LOG.debug("Another walk of the storage in {} is running; the automatic one is skipped", root);
            }
        } catch (IOException | StorageException | RuntimeException e) {
            LOG.warn(e, "The automatic walk of the storage in {} failed", root);
        } finally {
            if (claim != null) {
                withdrawClaim(claim);
            }
        }
    }

    /**
     * Under the lock of the statistics: if an automatic walk may run, records its claim of the root and returns the
     * time of the claim, else null.
     */
    private Instant claimRebuild() throws IOException {
        return files.locked(() -> {
            Instant now = clock.instant();
            StoredStatistics next = copyOf(current());
            if (!automaticRebuildAllowed(next.lastRebuild, next.walkClaimed, now)) {
                return null;
            }
            next.walkClaimed = now;
            writeBookkeeping(next, now);
            return now;
        });
    }

    /**
     * Under the lock of the statistics: removes the claim made at {@code claim} by an automatic walk that has ended,
     * whether it finished or not, unless another walk has claimed the root since. Never throws: if the claim stays,
     * the automatic walks wait for it to expire.
     */
    private void withdrawClaim(Instant claim) {
        try {
            files.locked(() -> {
                StoredStatistics next = copyOf(current());
                if (claim.equals(next.walkClaimed)) {
                    next.walkClaimed = null;
                    writeBookkeeping(next, clock.instant());
                }
                return null;
            });
        } catch (IOException | RuntimeException e) {
            LOG.warn(e, "Can't withdraw the claim of the walk of the storage in {}; the automatic walks wait {} hours for "
                    + "it to expire", root, CLAIM_EXPIRY.toHours());
        }
    }

    /**
     * Under the lock of the statistics: writes what the files hold with the bookkeeping of {@code next} changed, and
     * not the changes counted since.
     */
    private void writeBookkeeping(StoredStatistics next, Instant now) throws IOException {
        LocalDate today = LocalDate.ofInstant(now, zone);
        files.write(next, years(today), today);
        synchronized (counters) {
            stored = next;
        }
    }

    /**
     * The days are counted in {@link #zone}. Statistics kept in another one are read as they are: the next walk
     * counts the stored files in the new zone, while the removals of past days stay where the old one put them.
     */
    private void warnIfAnotherZone(String recorded) {
        if (recorded == null) {
            return;
        }
        try {
            if (ZoneId.of(recorded).normalized().equals(zone.normalized())) {
                return;
            }
        } catch (DateTimeException e) {
            // a zone this Java does not know is another zone
        }
        LOG.warn("The statistics of the storage in {} were kept in the zone {}, now in {}: the next walk counts the "
                + "stored files in the new zone, and the removals of past days stay in the old one", root, recorded,
                zone.getId());
    }

    /**
     * The totals of {@code info.properties}, or {@code null} if they can't be read: then there is nothing to compare.
     */
    private long[] infoPropertiesOrNull() {
        try {
            return files.readInfoProperties();
        } catch (IOException | RuntimeException e) {
            LOG.debug(e, "Can't read info.properties of the storage in {}", root);
            return null;
        }
    }

    /**
     * Counts a saved version of {@code bytes} bytes, replacing the one whose attributes are {@code previous}, if
     * there was one. Memory only.
     */
    void saved(long bytes, BasicFileAttributes previous) {
        Instant now = clock.instant();
        LocalDate today = LocalDate.ofInstant(now, zone);
        synchronized (counters) {
            pending.saved(today, bytes);
            if (sinceWalk != null) {
                sinceWalk.saved(today, bytes);
            }
            if (previous != null) {
                LocalDate versionDay = removedVersionDay(previous, now);
                pending.removed(today, versionDay, previous.size());
                if (sinceWalk != null) {
                    sinceWalk.removed(today, versionDay, previous.size());
                }
            }
        }
    }

    /**
     * Counts a deleted version, whose attributes are {@code previous}. Memory only.
     */
    void deleted(BasicFileAttributes previous) {
        Instant now = clock.instant();
        LocalDate today = LocalDate.ofInstant(now, zone);
        synchronized (counters) {
            LocalDate versionDay = removedVersionDay(previous, now);
            pending.removed(today, versionDay, previous.size());
            if (sinceWalk != null) {
                sinceWalk.removed(today, versionDay, previous.size());
            }
        }
    }

    /**
     * When a version modified at {@code modified} counts: then, but now for a time in the future, like that of a file
     * copied from a machine with its clock ahead; {@code null}, no date, for a time before {@link #DATED_SINCE}.
     */
    static Instant countedAt(Instant modified, Instant now) {
        if (modified.isAfter(now)) {
            return now;
        }
        return modified.isBefore(DATED_SINCE) ? null : modified;
    }

    /**
     * The day a version modified at {@code modified} counts on, as of {@code now}: the day of {@link #countedAt}, and
     * for an undated version the creation day of the history. One rule for the walk, which counts a version, and for
     * a save or a delete, which takes one away, so that both put it on the same day.
     */
    static LocalDate versionDay(Instant modified, Instant now, ZoneId zone, LocalDate creationDay) {
        Instant counted = countedAt(modified, now);
        return counted == null ? creationDay : LocalDate.ofInstant(counted, zone);
    }

    /**
     * Under {@link #counters}: the day a removed version is taken away from, by {@link #versionDay} with the creation
     * day of the history, and not before that day. The history keeps no day before its creation, so a removal there
     * would be lost when the year is written, and the totals with it; until a walk lowers the creation, a file older
     * than the history counts in the opening balance, which the creation day stands for.
     */
    private LocalDate removedVersionDay(BasicFileAttributes attributes, Instant now) {
        LocalDate creationDay = LocalDate.ofInstant(stored.history.created(), zone);
        LocalDate day = versionDay(attributes.lastModifiedTime().toInstant(), now, zone, creationDay);
        return day.isBefore(creationDay) ? creationDay : day;
    }

    /**
     * Begins a walk: from now on the changes are also counted for the walk. Returns its start.
     */
    Instant beginRebuild() {
        synchronized (counters) {
            sinceWalk = new DayChanges();
            return clock.instant();
        }
    }

    /**
     * Ends a walk that began at {@code walkStart}, measured the stored versions by day and found {@code earliest}
     * the earliest date of a file ({@code null} if there were none): the counts of the stored versions become what
     * it measured plus what changed since it began, and all the files are written. The days after today, which a
     * clock that ran ahead left, are dropped with the files of their years: the walk has counted their versions
     * today, and a file of a later year would bring them back with the next start.
     */
    void finishRebuild(Instant walkStart, DayChanges measured, Instant earliest) throws StorageException {
        try {
            files.locked(() -> {
                Instant now = clock.instant();
                LocalDate today = LocalDate.ofInstant(now, zone);
                DayChanges walk;
                DayChanges taken;
                // At once: a change in one set and not in the other would be counted twice or lost.
                synchronized (counters) {
                    walk = sinceWalk != null ? sinceWalk : new DayChanges();
                    sinceWalk = null;
                    taken = take();
                }
                StoredStatistics written = null;
                try {
                    StoredStatistics next = copyOf(current());
                    // The kept versions of the changes are measured; their removals are not.
                    next.history.apply(taken);
                    next.history.replaceKept(measured, walk);
                    if (earliest != null) {
                        next.history.lowerCreated(earliest);
                    }
                    next.history.removeAfter(today);
                    next.lastRebuild = walkStart;
                    next.lastFlush = now;
                    files.deleteTemporaryFiles();
                    files.deleteYearsAfter(today.getYear());
                    files.write(next, allYears(next.history, today), today);
                    written = next;
                } finally {
                    settle(taken, written);
                }
                return null;
            });
        } catch (IOException | RuntimeException e) {
            // Unchecked too, as the OverlappingFileLockException of a lock this process holds through another path:
            // an explicit rebuild() throws only a StorageException, and the walk is aborted as for any failure.
            throw new StorageException("Can't write the statistics of the storage in " + root, e, null);
        }
    }

    /**
     * Ends a walk that failed.
     */
    void abortRebuild() {
        synchronized (counters) {
            sinceWalk = null;
        }
    }

    /**
     * Writes the changes counted since the last write and, on a new day or an hour after the last one, a measure of
     * the volume.
     * Never throws: if the files can't be written, the changes wait for the next flush and a warning is logged, once
     * for a series of failures.
     */
    void flush() {
        if (!tracking) {
            return;
        }
        boolean volumeDue = volumeDue(clock.instant());
        synchronized (counters) {
            if (pending.isEmpty() && !volumeDue) {
                return;
            }
        }
        try {
            files.locked(() -> {
                writeChanges();
                return null;
            });
            flushFailing = false;
        } catch (IOException | RuntimeException e) {
            if (!flushFailing) {
                flushFailing = true;
                LOG.warn(e, "Can't write the statistics of the storage in {}; the changes are kept in memory for the next "
                        + "attempt", root);
            } else {
                LOG.debug(e, "Still can't write the statistics of the storage in {}", root);
            }
        }
    }

    /**
     * Under the lock of the statistics. The changes are taken only now, after the lock: a walk that ends meanwhile
     * takes them itself, so a change is never added both by the walk and on top of it.
     */
    private void writeChanges() throws IOException {
        Instant now = clock.instant();
        LocalDate today = LocalDate.ofInstant(now, zone);
        DayChanges taken = take();
        StoredStatistics written = null;
        DayChanges volume;
        try {
            volume = volumeDue(now) ? measureVolume(today) : new DayChanges();
            if (!taken.isEmpty() || !volume.isEmpty()) {
                StoredStatistics next = copyOf(current());
                next.history.apply(taken);
                next.history.apply(volume);
                next.lastFlush = now;
                files.write(next, years(today, taken, volume), today);
                written = next;
            }
        } finally {
            settle(taken, written);
        }
        if (!volume.isEmpty()) {
            lastVolume = now;
        }
    }

    private boolean volumeDue(Instant now) {
        Instant last = lastVolume;
        return last == null || !LocalDate.ofInstant(last, zone).equals(LocalDate.ofInstant(now, zone))
                || !now.isBefore(last.plus(VOLUME_INTERVAL));
    }

    private DayChanges measureVolume(LocalDate today) {
        DayChanges volume = new DayChanges();
        try {
            long[] measure = volumeMeter.measure(root);
            volume.volume(today, measure[0], measure[1]);
        } catch (IOException | RuntimeException e) {
            LOG.debug(e, "Can't measure the volume of the storage in {}", root);
        }
        return volume;
    }

    /**
     * Takes the changes not yet written for a write, which ends with {@link #settle}.
     */
    private DayChanges take() {
        synchronized (counters) {
            DayChanges taken = pending;
            pending = new DayChanges();
            inFlight = taken;
            return taken;
        }
    }

    /**
     * Ends a write: what was written becomes what the files hold; if nothing was, the changes go back to wait for
     * the next write.
     */
    private void settle(DayChanges taken, StoredStatistics written) {
        synchronized (counters) {
            inFlight = null;
            if (written != null) {
                stored = written;
            } else if (!taken.isEmpty()) {
                DayChanges all = new DayChanges();
                all.addAll(taken);
                all.addAll(pending);
                pending = all;
            }
        }
    }

    /**
     * What the files hold, under the lock of the statistics. Tracking, the files are read again only if another
     * instance has written them since; what that one wrote wins, but for an earlier creation time and the start of
     * the tracking, if it had none.
     */
    private StoredStatistics current() throws IOException {
        if (!tracking) {
            StoredStatistics read = files.read(zone);
            return read != null ? read : fresh(null, files.readInfoProperties());
        }
        StoredStatistics own;
        synchronized (counters) {
            own = stored;
        }
        if (files.generation() == own.generation) {
            return own;
        }
        StoredStatistics read = files.read(zone);
        if (read == null) {
            return own;
        }
        read.history.lowerCreated(own.history.created());
        return withTracking(read, own.trackingSince);
    }

    /**
     * The statistics of a storage that has none yet, created at the earlier of the creation of the root and now;
     * {@code opening} holds the totals of {@code info.properties}, if any. The root is dated by the rule of the
     * versions, {@link #countedAt}: created before {@link #DATED_SINCE}, it has no date and the storage begins now.
     */
    private StoredStatistics fresh(Instant trackingSince, long[] opening) {
        Instant now = clock.instant();
        Instant created = now;
        try {
            Instant rootCreated = countedAt(
                    Files.readAttributes(root, BasicFileAttributes.class).creationTime().toInstant(), now);
            if (rootCreated != null) {
                created = rootCreated;
            }
        } catch (IOException e) {
            // The root is there, since init() checked it; without its time the storage begins now.
        }
        StoredStatistics fresh = new StoredStatistics();
        fresh.generation = -1; // what StatisticsFiles.generation() gives for no files
        fresh.trackingSince = trackingSince;
        fresh.history = new DayHistory(created, firstExactDay(trackingSince), zone);
        if (opening != null) {
            fresh.history.setOpening(opening[0], opening[1]);
        }
        return fresh;
    }

    /**
     * Statistics written by a walk without tracking have no start of the tracking: it is {@code since} then.
     */
    private StoredStatistics withTracking(StoredStatistics statistics, Instant since) {
        if (statistics.trackingSince == null) {
            DayHistory history = statistics.history;
            DayHistory rebased = new DayHistory(history.created(), firstExactDay(since), zone);
            history.days().forEach(rebased::put);
            rebased.setOpening(history.openingFiles(), history.openingBytes());
            statistics.trackingSince = since;
            statistics.history = rebased;
        }
        return statistics;
    }

    /**
     * The day the tracking began knows only the changes after its start, so the first exact day is the next one.
     */
    private LocalDate firstExactDay(Instant trackingSince) {
        return trackingSince == null ? null : LocalDate.ofInstant(trackingSince, zone).plusDays(1);
    }

    private static StoredStatistics copyOf(StoredStatistics statistics) {
        StoredStatistics copy = new StoredStatistics();
        copy.history = statistics.history.copy();
        copy.trackingSince = statistics.trackingSince;
        copy.lastRebuild = statistics.lastRebuild;
        copy.walkClaimed = statistics.walkClaimed;
        copy.lastFlush = statistics.lastFlush;
        copy.generation = statistics.generation;
        copy.infoFiles = statistics.infoFiles;
        copy.infoBytes = statistics.infoBytes;
        copy.damaged = statistics.damaged;
        copy.zone = statistics.zone;
        return copy;
    }

    /**
     * The years of the changes and the current one: the files a flush rewrites.
     */
    private static Set<Integer> years(LocalDate today, DayChanges... changes) {
        Set<Integer> years = new TreeSet<>();
        years.add(today.getYear());
        for (DayChanges c : changes) {
            c.days().keySet().forEach(day -> years.add(day.getYear()));
        }
        return years;
    }

    /**
     * Every year from the first day of the history to today: the files a walk rewrites.
     */
    private static Set<Integer> allYears(DayHistory history, LocalDate today) {
        LocalDate first = history.created().atZone(history.zone()).toLocalDate();
        if (!history.days().isEmpty() && history.days().firstKey().isBefore(first)) {
            first = history.days().firstKey();
        }
        Set<Integer> years = new TreeSet<>();
        years.add(today.getYear());
        for (int year = first.getYear(); year < today.getYear(); year++) {
            years.add(year);
        }
        return years;
    }

    private LocalDate today() {
        return LocalDate.ofInstant(clock.instant(), zone);
    }

    /**
     * Stops the threads and writes what is counted. The jobs still to come are dropped; an automatic walk under way
     * stops at its next file without writing its counts and withdraws its claim, and a flush under way ends. Both get {@link #CLOSE_WAIT} together, so
     * that nothing they do writes after this returns; a thread still busy then, as one waiting for the lock another
     * process holds, is left to end by itself. The storage goes on working; what it counts afterwards stays in memory.
     * A second call does nothing.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        // The walk sees the flag at its next file.
        ScheduledThreadPoolExecutor[] schedulers = {walker, executor};
        for (ScheduledThreadPoolExecutor scheduler : schedulers) {
            if (scheduler != null) {
                scheduler.shutdown();
            }
        }
        boolean interrupted = false;
        Duration wait = closeWait;
        long deadline = System.nanoTime() + wait.toNanos();
        try {
            for (ScheduledThreadPoolExecutor scheduler : schedulers) {
                if (scheduler != null
                        && !scheduler.awaitTermination(deadline - System.nanoTime(), TimeUnit.NANOSECONDS)) {
                    LOG.info("A thread of the statistics of the storage in {} is still busy after {} s; it is left to end by "
                            + "itself", root, wait.toSeconds());
                }
            }
        } catch (InterruptedException e) {
            interrupted = true;
        }
        try {
            flush();
        } finally {
            // Only after the flush: an interrupted thread can't lock the file of the statistics.
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * The statistics with the changes not yet written: from memory while tracking, else read from the disk.
     */
    private Snapshot snapshot() throws StorageException {
        if (tracking) {
            synchronized (counters) {
                DayChanges changes = new DayChanges();
                if (inFlight != null) {
                    changes.addAll(inFlight);
                }
                changes.addAll(pending);
                return new Snapshot(stored, changes);
            }
        }
        try {
            StoredStatistics read = files.read(zone);
            return new Snapshot(read != null ? read : fresh(null, files.readInfoProperties()), new DayChanges());
        } catch (IOException e) {
            throw new StorageException("Can't read the statistics of the storage in " + root, e, null);
        }
    }

    private record Snapshot(StoredStatistics stored, DayChanges changes) {
    }

    @Override
    public long getFileCount() throws StorageException {
        Snapshot snapshot = snapshot();
        return snapshot.stored().history.files(snapshot.changes());
    }

    @Override
    public long getTotalSize() throws StorageException {
        Snapshot snapshot = snapshot();
        return snapshot.stored().history.bytes(snapshot.changes());
    }

    @Override
    public Instant getCreated() throws StorageException {
        return snapshot().stored().history.created();
    }

    @Override
    public Instant getLastRebuild() throws StorageException {
        return snapshot().stored().lastRebuild;
    }

    @Override
    public ZoneId getZone() {
        return zone;
    }

    @Override
    public List<DayInfo> getDays(LocalDate from, LocalDate to) throws StorageException {
        Snapshot snapshot = snapshot();
        return snapshot.stored().history.days(from, to, today(), snapshot.changes());
    }
}
