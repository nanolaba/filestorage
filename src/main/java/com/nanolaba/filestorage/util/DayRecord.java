package com.nanolaba.filestorage.util;

/**
 * The primary values of one day: the versions of files saved that day which are still there ({@code kept}), which are
 * deleted or replaced since ({@code gone}), the versions deleted or replaced that day ({@code removed}), and the last
 * measure of the volume (-1 if none). The counts of {@code kept} may be negative while a change is not yet matched by
 * a walk of the storage.
 * <p>
 * Used by the storages of this library; not part of its API, and may change in any release.
 *
 * @param keptFiles    versions saved that day that are still stored
 * @param keptBytes    their size
 * @param goneFiles    versions saved that day that are deleted or replaced since
 * @param goneBytes    their size
 * @param removedFiles versions deleted or replaced that day
 * @param removedBytes their size
 * @param volumeTotal  size of the volume, the last measure of the day, or -1 if there was none
 * @param volumeFree   free space on the volume, the last measure of the day, or -1 if there was none
 */
public record DayRecord(long keptFiles, long keptBytes, long goneFiles, long goneBytes,
                        long removedFiles, long removedBytes, long volumeTotal, long volumeFree) {

    static final DayRecord EMPTY = new DayRecord(0, 0, 0, 0, 0, 0, -1, -1);

    /**
     * The counts are added; the volume is taken from {@code delta} if it has a measure, else it stays.
     */
    DayRecord plus(DayRecord delta) {
        boolean measured = delta.volumeTotal >= 0;
        return new DayRecord(keptFiles + delta.keptFiles, keptBytes + delta.keptBytes,
                goneFiles + delta.goneFiles, goneBytes + delta.goneBytes,
                removedFiles + delta.removedFiles, removedBytes + delta.removedBytes,
                measured ? delta.volumeTotal : volumeTotal, measured ? delta.volumeFree : volumeFree);
    }

    DayRecord withKept(long files, long bytes) {
        return new DayRecord(files, bytes, goneFiles, goneBytes, removedFiles, removedBytes, volumeTotal, volumeFree);
    }
}
