package com.nanolaba.filestorage.plain;

import com.nanolaba.filestorage.StorageException;
import com.nanolaba.filestorage.StorageFileDamagedException;

import java.io.IOException;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * The segments of a {@link PackStorage} and the files in them. It only reads.
 */
final class PackContents {

    private final PackDisk disk;
    /** A file at the very end of a live log can still be replaced by an uncommitted staged file. */
    private volatile PackLocation lastFile;
    final PackIndex index = new PackIndex();
    final ConcurrentSkipListMap<Integer, PackSegment> segments = new ConcurrentSkipListMap<>();

    /**
     * Finds the segments in a root; {@link #load} them in their order then.
     */
    PackContents(Path root, PackDisk disk) throws IOException {
        this(disk);
        for (Path file : PackSegment.files(root)) {
            PackSegment segment = PackSegment.open(file);
            segments.put(segment.number(), segment);
        }
    }

    PackContents(PackDisk disk) {
        this.disk = disk;
    }

    /**
     * Reads the entries of a segment into the index: the last one about a file is what counts.
     */
    PackSegment.Entries load(PackSegment segment) throws IOException {
        PackSegment.Entries entries = segment.entries();
        apply(segment, entries.all());
        return entries;
    }

    void apply(PackSegment segment, List<PackEntry> entries) throws IOException {
        for (PackEntry entry : entries) {
            switch (entry.kind()) {
                case FILE -> {
                    lastFile = entry.location(segment.number());
                    index.put(entry.id(), lastFile);
                }
                case DELETE -> index.remove(entry.id());
                case COMMIT -> commit(segment, entry);
                default -> {
                    // A staged file is none until its commit.
                }
            }
        }
    }

    /**
     * The content is in the same segment or in an older one. If that one is gone, the content was copied before, and the
     * copy comes later; if it ends too early, as in a copy made while the storage was in use, the older version stays.
     */
    private void commit(PackSegment segment, PackEntry entry) throws IOException {
        PackLocation target = entry.target();
        PackSegment holder = segments.get(target.segment());
        if (holder != null && (holder == segment || isLongEnough(holder, target))) {
            index.put(entry.id(), target);
        }
    }

    private static boolean isLongEnough(PackSegment holder, PackLocation target) throws IOException {
        try {
            return target.offset() + PackEntry.size(target.length())
                    <= RefusedAccess.look(() -> Files.size(holder.file()));
        } catch (NoSuchFileException e) {
            // Deleted since the reader listed the segments: it finds the copy when it lists them again.
            return true;
        }
    }

    /**
     * Forgets the segments that are not among these any more, and the files that the index still has in them: all of them
     * were deleted, or copied to a newer segment, which must have been read before.
     */
    void retain(Set<Path> files) {
        segments.values().removeIf(segment -> !files.contains(segment.file()));
        List<Long> gone = new ArrayList<>();
        index.forEach((id, place) -> {
            if (!segments.containsKey(place.segment())) {
                gone.add(id);
            }
        });
        gone.forEach(index::remove);
    }

    /**
     * The content of a file, or {@code null} if there is no such file.
     */
    byte[] read(long id) throws StorageException {
        PackLocation place = index.get(id);
        while (place != null) {
            try {
                return read(id, place);
            } catch (IOException e) {
                PackLocation failed = place;
                place = index.get(id);
                if (failed.equals(place)) {
                    throw new StorageException("Can't read file for id '" + id + "'", e, id);
                }
                // The file has been copied to another segment since, and this one deleted.
            }
        }
        return null;
    }

    /**
     * The content at this place.
     */
    byte[] read(long id, PackLocation place) throws IOException, StorageFileDamagedException {
        PackSegment segment = segments.get(place.segment());
        if (segment == null) {
            throw new NoSuchFileException("segment " + place.segment());
        }
        boolean last = place.equals(lastFile);
        // What is beyond the end of the file stays zero, which the checksums find.
        byte[] bytes = new byte[PackEntry.HEADER_SIZE + place.length()];
        try (FileChannel file = RefusedAccess.look(() -> disk.open(segment.file()))) {
            Channels.newInputStream(file.position(place.offset())).readNBytes(bytes, 0, bytes.length);
        }
        PackEntry entry = PackEntry.decode(bytes, place.offset(), segment.salt());
        byte[] content = Arrays.copyOfRange(bytes, PackEntry.HEADER_SIZE, bytes.length);
        if (entry == null || entry.id() != id || !entry.isContent(content)
                || last && entry.kind() != PackEntry.Kind.FILE) {
            throw new StorageFileDamagedException(id);
        }
        return content;
    }
}
