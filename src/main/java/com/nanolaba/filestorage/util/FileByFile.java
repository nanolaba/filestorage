package com.nanolaba.filestorage.util;

import com.nanolaba.filestorage.IStorage;
import com.nanolaba.filestorage.StorageException;
import com.nanolaba.logging.LOG;

/**
 * Does something with every file of a storage, one after another, while the application works: a file that fails is
 * logged and left as it is, and the others go on, or one damaged file would stop every run at the same place.
 * <p>
 * Used by the storages of this library; not part of its API, and may change in any release.
 */
public final class FileByFile {

    /**
     * So many files one after another don't fail each for a reason of its own: the disk is full or gone.
     */
    private static final int MAX_FAILURES_IN_A_ROW = 100;

    private final String work;
    private final String done;
    private long filesDone;
    private long failed;
    private int failedInARow;
    private StorageException firstFailure;
    private Long firstFailedId;

    /**
     * One run over the files.
     *
     * @param work what the run is called in the log and in the exceptions, such as "migration"
     * @param done what has happened to a file then, such as "moved"
     */
    public FileByFile(String work, String done) {
        this.work = work;
        this.done = done;
    }

    /**
     * What is done with a file.
     */
    public interface Step {

        /**
         * Handles one file.
         *
         * @param id the id of the file
         * @return whether something was done; {@code false} if this file didn't need it
         * @throws StorageException if it failed: the file is counted and the run goes on
         */
        boolean run(Long id) throws StorageException;
    }

    /**
     * Runs the step for every file of the storage. It ends early after 100 failures in a row, since then the storage
     * fails and not the files, and between two files when its thread is interrupted.
     *
     * @param storage whose files
     * @param step    what to do with each
     * @return for how many files the step did something
     * @throws StorageException if the step failed for a file, the files can't be listed or the thread was interrupted
     */
    public long run(IStorage storage, Step step) throws StorageException {
        storage.forEachId(id -> run(step, id));
        if (failed > 0) {
            throw new StorageException("The " + work + " is not complete: " + filesDone + " files " + done + ", "
                    + failed + " failed and stay as they are, see the log", firstFailure, firstFailedId);
        }
        LOG.info("The {} is complete: {} files {}", work, filesDone, done);
        return filesDone;
    }

    private void run(Step step, Long id) throws StorageException {
        if (Thread.currentThread().isInterrupted()) {
            throw interrupted(null, id);
        }
        try {
            if (step.run(id)) {
                filesDone++;
            }
            failedInARow = 0;
        } catch (StorageException e) {
            if (Thread.currentThread().isInterrupted()) {
                // It closed the file being read or written: nothing is wrong with the file.
                throw interrupted(e, id);
            }
            LOG.warn(e, "The {} failed for the file {}, which stays as it is", work, id);
            failed++;
            failedInARow++;
            if (firstFailure == null) {
                firstFailure = e;
                firstFailedId = id;
            }
            if (failedInARow == MAX_FAILURES_IN_A_ROW) {
                throw new StorageException("The " + work + " has stopped after " + failedInARow + " failures in a row, "
                        + filesDone + " files " + done + ": run it again when the storage works", e, id);
            }
        }
    }

    private StorageException interrupted(StorageException cause, Long id) {
        return new StorageException("The " + work + " was interrupted, " + filesDone + " files " + done
                + ": run it again for the rest", cause, id);
    }
}
