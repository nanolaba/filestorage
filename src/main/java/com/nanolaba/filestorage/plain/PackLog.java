package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;
import com.nanolaba.filestorage.util.IdLocks;
import com.nanolaba.logging.LOG;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.IntFunction;

/**
 * Writes the segments of a {@link PackStorage}: every change is an entry at the end of the last one, and what counts for
 * a file is the last entry about it.
 * <p>
 * The caller holds the lock of the id while it changes a file, so the index changes in the order of the entries.
 */
final class PackLog {

    private final Path root;
    private final PackDisk disk;
    private final int segmentSize;
    private final boolean sync;
    private final PackContents contents;
    private final Object compacting = new Object();
    /**
     * The staged files that are neither committed nor discarded: their segments stay.
     */
    private final Set<PackLocation> staged = new HashSet<>();

    private PackSegment last;
    /**
     * The last segment, open for writing. Not a FileChannel: an interrupt of one thread would close it for all.
     */
    private RandomAccessFile out;
    private List<PackEntry> entries;
    private int end;
    /**
     * Whether a file could not be forced to the disk. The system may say the next time that all is well, though it has
     * given up what it could not write.
     */
    private boolean failed;

    /**
     * A file that has been copied to the last segment.
     */
    private record Copy(long id, PackLocation from, PackLocation to) {
    }

    /**
     * Opens the segments in a root that nobody else uses: temporary files are deleted, and so is what a save that was
     * cut off has left at the end.
     */
    PackLog(Path root, PackDisk disk, int segmentSize, boolean sync) throws IOException {
        this.root = root;
        this.disk = disk;
        this.segmentSize = segmentSize;
        this.sync = sync;
        try (DirectoryStream<Path> files = Files.newDirectoryStream(root, "*" + PackSegment.TEMP_SUFFIX)) {
            for (Path file : files) {
                Files.delete(file);
            }
        }
        contents = new PackContents(root, disk);
        if (contents.segments.isEmpty()) {
            contents.segments.put(1, PackSegment.create(root, 1, disk));
        }
        for (PackSegment segment : contents.segments.values()) {
            PackSegment.Entries read = contents.load(segment);
            last = segment;
            entries = read.all();
            end = read.end();
            if (!read.listed() && segment.number() != contents.segments.lastKey()) {
                writeList();
            }
        }
        out = new RandomAccessFile(last.file().toFile(), "rw");
        if (out.length() > end) {
            LOG.warn("Dropped the last {} bytes of {}: a save that was cut off", out.length() - end, last.file());
            out.setLength(end);
        }
    }

    PackIndex index() {
        return contents.index;
    }

    /**
     * The content of a file, or {@code null} if there is no such file.
     */
    byte[] read(long id) throws StorageException {
        return contents.read(id);
    }

    void save(long id, byte[] content) throws IOException {
        index().put(id, append(offset -> PackEntry.content(PackEntry.Kind.FILE, id, offset, content), content, sync));
    }

    void delete(long id) throws IOException {
        if (index().get(id) != null) {
            append(offset -> PackEntry.delete(id, offset), new byte[0], sync);
            index().remove(id);
        }
    }

    /**
     * Writes a content that is no version of the file until {@link #commit}. Its segment stays until {@link #release}.
     */
    synchronized PackLocation stage(long id, byte[] content) throws IOException {
        PackLocation place = append(offset -> PackEntry.content(PackEntry.Kind.STAGED, id, offset, content), content,
                sync);
        staged.add(place);
        return place;
    }

    void commit(long id, PackLocation place) throws IOException {
        append(offset -> PackEntry.commit(id, offset, place), new byte[0], sync);
        index().put(id, place);
    }

    synchronized void release(PackLocation place) {
        staged.remove(place);
    }

    /**
     * Writes an entry at the end of the last segment. If it fails, nothing of it is left, or the change would be there
     * when the storage is opened again.
     */
    private synchronized PackLocation append(IntFunction<PackEntry> maker, byte[] content, boolean force)
            throws IOException {
        if (end >= segmentSize) {
            startSegment();
        }
        PackEntry entry = maker.apply(end);
        try {
            out.seek(end);
            out.write(entry.encode(last.salt(), content));
            if (force) {
                force();
            }
        } catch (IOException e) {
            try {
                out.setLength(end);
            } catch (IOException cutting) {
                e.addSuppressed(cutting);
            }
            throw e;
        }
        entries.add(entry);
        end = entry.end();
        return entry.location(last.number());
    }

    private void force() throws IOException {
        try {
            disk.force(out);
        } catch (IOException e) {
            failed = true;
            throw e;
        }
    }

    /**
     * The full segment is forced to the disk whatever the settings say, so only the last one can end anywhere after a
     * power loss.
     */
    private void startSegment() throws IOException {
        force();
        PackSegment next = PackSegment.create(root, last.number() + 1, disk);
        RandomAccessFile opened = new RandomAccessFile(next.file().toFile(), "rw");
        out.close();
        writeList();
        out = opened;
        contents.segments.put(next.number(), next);
        last = next;
        entries = new ArrayList<>();
        end = PackSegment.HEADER_SIZE;
    }

    /**
     * Writes the list of the last segment, unless its entries have to be checked when they are read again.
     */
    private void writeList() {
        if (failed) {
            return;
        }
        try {
            last.writeList(entries);
        } catch (IOException e) {
            LOG.warn(e, "Can't write {}, the list of a segment: the storage reads the whole segment when it is opened",
                    last.list());
        }
    }

    /**
     * Forces the last segment to the disk and closes it; every change fails from now on.
     */
    synchronized void close() throws IOException {
        try (RandomAccessFile ignored = out) {
            force();
            writeList();
        }
    }

    /**
     * Copies the files out of the segments that are mostly garbage and deletes these, while files are saved and read.
     */
    void compact(IdLocks locks) throws IOException {
        synchronized (compacting) {
            int compacted = 0;
            for (PackSegment segment : garbage()) {
                List<PackEntry> all = segment.entries().all();
                if (copyFiles(segment, all, locks)) {
                    copyMarks(segment, all, locks);
                    if (delete(segment)) {
                        compacted++;
                    }
                }
            }
            if (compacted > 0) {
                LOG.info("Compacted {} segments of the storage in {}", compacted, root);
            }
        }
    }

    /**
     * The segments with less in use than not, the oldest first. The last one gives way to a new segment if it is one.
     */
    private synchronized List<PackSegment> garbage() throws IOException {
        Map<Integer, Long> used = new HashMap<>();
        index().forEach((id, place) -> used.merge(place.segment(), (long) PackEntry.size(place.length()), Long::sum));
        if (isGarbage(used.get(last.number()), end)) {
            startSegment();
        }
        List<PackSegment> garbage = new ArrayList<>();
        for (PackSegment segment : contents.segments.headMap(last.number()).values()) {
            if (isGarbage(used.get(segment.number()), Files.size(segment.file()))
                    && staged.stream().noneMatch(place -> place.segment() == segment.number())) {
                garbage.add(segment);
            }
        }
        return garbage;
    }

    private static boolean isGarbage(Long used, long size) {
        return 2 * (used == null ? 0 : used) < size - PackSegment.HEADER_SIZE;
    }

    /**
     * Copies the current files of a segment to the end of the last one. {@code false} if one of them is damaged.
     */
    private boolean copyFiles(PackSegment segment, List<PackEntry> all, IdLocks locks) throws IOException {
        List<Copy> copies = new ArrayList<>();
        boolean whole = true;
        for (PackEntry entry : all) {
            PackLocation from = entry.location(segment.number());
            whole &= locks.<Boolean, IOException>withLock(entry.id(), () -> {
                if (from.equals(index().get(entry.id()))) {
                    byte[] content;
                    try {
                        content = contents.read(entry.id(), from);
                    } catch (StorageFileDamagedException e) {
                        LOG.warn("The file {} is damaged: the segment {} is not compacted", entry.id(), segment.file());
                        return false;
                    }
                    copies.add(new Copy(entry.id(), from, append(offset -> PackEntry.content(PackEntry.Kind.FILE,
                            entry.id(), offset, content), content, false)));
                }
                return true;
            });
        }
        forceCopies();
        for (Copy copy : copies) {
            locks.withLock(copy.id(), () -> {
                // A version saved since then comes later in the log too.
                if (copy.from().equals(index().get(copy.id()))) {
                    index().put(copy.id(), copy.to());
                }
                return null;
            });
        }
        return whole;
    }

    private synchronized void forceCopies() throws IOException {
        force();
        if (failed) {
            throw new IOException("The disk has failed to keep a file: nothing is compacted until the storage is opened "
                    + "again");
        }
    }

    /**
     * Copies the marks of a segment that still say something: a commit of a content that is current, and the delete of a
     * file that an older segment still holds, which would be back without it.
     */
    private void copyMarks(PackSegment segment, List<PackEntry> all, IdLocks locks) throws IOException {
        Set<Long> deleted = new HashSet<>();
        for (PackEntry entry : all) {
            if (entry.kind() == PackEntry.Kind.DELETE) {
                deleted.add(entry.id());
            }
        }
        Set<Long> held = new HashSet<>();
        for (PackSegment older : contents.segments.headMap(segment.number()).values()) {
            for (PackEntry entry : older.entries().all()) {
                if (entry.kind() != PackEntry.Kind.DELETE && deleted.contains(entry.id())) {
                    held.add(entry.id());
                }
            }
        }
        for (PackEntry entry : all) {
            locks.<Void, IOException>withLock(entry.id(), () -> {
                PackLocation current = index().get(entry.id());
                if (entry.kind() == PackEntry.Kind.COMMIT && entry.target().equals(current)) {
                    append(offset -> PackEntry.commit(entry.id(), offset, current), new byte[0], false);
                } else if (entry.kind() == PackEntry.Kind.DELETE && current == null && held.remove(entry.id())) {
                    append(offset -> PackEntry.delete(entry.id(), offset), new byte[0], false);
                }
                return null;
            });
        }
    }

    /**
     * Deletes a segment, its list first: a list without a segment would stay for ever. The names are forced to the disk
     * one by one, since a mark may be dropped only once the older segments are gone.
     */
    private synchronized boolean delete(PackSegment segment) throws IOException {
        forceCopies();
        try {
            disk.delete(segment.list());
            disk.delete(segment.file());
        } catch (IOException e) {
            LOG.warn(e, "Can't delete the compacted segment {}; the next rebuild() tries again", segment.file());
            return false;
        }
        contents.segments.remove(segment.number());
        disk.directorySync.force(root);
        return true;
    }
}
