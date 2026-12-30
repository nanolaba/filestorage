package com.nanolaba.filestorage.plain;

import java.io.IOException;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.SortedMap;
import java.util.TreeMap;

/**
 * The index of a reader of a live pack log. Only the last segment can grow and only its last entry can be
 * withdrawn. A compaction can take away any older segment, even one whose delete the reader never saw.
 */
final class PackFollower {

    private final Path root;
    private final PackDisk disk;
    private View view;

    PackFollower(Path root, PackDisk disk) throws IOException {
        this.root = root;
        this.disk = disk;
        refresh();
    }

    /**
     * List first. If a successor is there, the writer has finished the current segment and we can read it to
     * the end. Otherwise we must come back to this segment, even if the writer moves on in the meantime.
     * <p>
     * A segment that is gone when it is opened was compacted after the listing. What is current in it was copied to
     * the end of the log before, so we read on to the end and list again until nothing is missing.
     */
    synchronized PackContents refresh() throws IOException {
        Set<String> missing = new HashSet<>();
        while (true) {
            Set<Path> files = Set.copyOf(RefusedAccess.look(() -> disk.list(root)));
            View next = view;
            // Never resume a partially applied scan after an I/O failure.
            view = null;
            if (next == null || !next.follow(files)) {
                next = new View(disk);
                next.follow(files);
            }
            view = next;
            if (next.missing == null) {
                return next.contents;
            }
            if (!missing.add(next.missing.getFile())) {
                // Listed again although it was not there: this is no compaction.
                throw next.missing;
            }
        }
    }

    private static final class View {

        private final PackContents contents;
        /** The segments that have been read. */
        private final Set<Path> files = new HashSet<>();
        /** A missing or short list may later account for an entry skipped during a rollover. */
        private final Map<Path, PackSegment.Tail> gaps = new HashMap<>();
        private PackSegment last;
        private PackSegment.Tail tail;
        /** Why a listed segment could not be read, or {@code null} if all of them were. */
        private NoSuchFileException missing;

        View(PackDisk disk) {
            contents = new PackContents(disk);
        }

        /**
         * False if the index must be made anew. If the last entry changed or its segment is gone, replaying the newer
         * ones cannot restore a file from an older segment.
         */
        boolean follow(Set<Path> listed) throws IOException {
            missing = null;
            for (PackSegment.Tail gap : gaps.values()) {
                if (Boolean.TRUE.equals(find(gap::listGrew))) {
                    return false;
                }
            }
            SortedMap<Integer, PackSegment> added = new TreeMap<>();
            for (Path file : listed) {
                if (!files.contains(file)) {
                    PackSegment segment = find(() -> PackSegment.open(file));
                    if (segment != null) {
                        added.put(segment.number(), segment);
                    }
                }
            }
            if (last != null) {
                List<PackEntry> entries = find(() -> tail.next(!added.isEmpty()));
                // A listing during a rollover may have missed a segment. If it belongs before one we already
                // applied, replay in order so that the last version of each file still wins.
                if (entries == null || !added.headMap(last.number()).isEmpty()) {
                    return false;
                }
                apply(last, tail, entries);
            }
            for (PackSegment segment : added.values()) {
                PackSegment.Tail start = segment.new Tail();
                List<PackEntry> entries = find(() -> start.next(false));
                if (entries != null) {
                    contents.segments.put(segment.number(), segment);
                    apply(segment, start, entries);
                    files.add(segment.file());
                    last = segment;
                    tail = start;
                }
            }
            if (missing == null && files.size() != listed.size()) {
                files.retainAll(listed);
                gaps.keySet().retainAll(files);
                contents.retain(files);
            }
            return true;
        }

        private void apply(PackSegment segment, PackSegment.Tail cursor, List<PackEntry> entries) throws IOException {
            contents.apply(segment, entries);
            if (cursor.needsList()) {
                gaps.put(segment.file(), cursor);
            } else {
                gaps.remove(segment.file());
            }
        }

        /**
         * What the look at a segment gives, or {@code null} if the segment is gone.
         */
        private <T> T find(RefusedAccess.Attempt<T> look) throws IOException {
            try {
                return RefusedAccess.look(look);
            } catch (NoSuchFileException e) {
                missing = e;
                return null;
            }
        }
    }
}
