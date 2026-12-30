package com.nanolaba.filestorage.plain;

import com.nanolaba.logging.LOG;

import java.io.BufferedInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.zip.CRC32;

/**
 * A large file of a {@link PackStorage}, {@code 000001.pack}: a header of 24 bytes, which is {@code NANOPACK}, a random
 * salt, the number and a CRC-32 of these, then the {@link PackEntry entries} one after another. Entries are only added at
 * the end, and only to the last segment.
 * <p>
 * {@code 000001.idx} beside it is the list of its entries, their headers alone, so that opening the storage does not mean
 * to read everything. It may be short or missing: the rest of the entries is then read from the segment.
 *
 * @param salt makes the checksums of the entries good in this segment only
 */
record PackSegment(int number, Path file, long salt) {

    static final int HEADER_SIZE = 24;

    static final String TEMP_SUFFIX = ".tmp";

    private static final long MAGIC = 0x4E414E4F5041434BL;

    private static final Pattern NAME = Pattern.compile("(\\d{6,9})\\.pack");

    /**
     * The entries of a segment.
     *
     * @param listed whether all of them were in the list
     */
    record Entries(List<PackEntry> all, boolean listed) {

        /**
         * Where the last of them ends.
         */
        int end() {
            return all.isEmpty() ? HEADER_SIZE : all.get(all.size() - 1).end();
        }
    }

    private static byte[] header(int number, long salt) {
        ByteBuffer header = ByteBuffer.allocate(HEADER_SIZE).putLong(MAGIC).putLong(salt).putInt(number);
        CRC32 crc = new CRC32();
        crc.update(header.array(), 0, 20);
        return header.putInt((int) crc.getValue()).array();
    }

    /**
     * Makes a new segment. It has its name only once its header is on the disk, so one without a header is damaged.
     */
    static PackSegment create(Path root, int number, PackDisk disk) throws IOException {
        Path file = root.resolve(String.format(Locale.ROOT, "%06d.pack", number));
        Path temp = root.resolve(file.getFileName() + TEMP_SUFFIX);
        long salt = new SecureRandom().nextLong();
        try (RandomAccessFile out = new RandomAccessFile(temp.toFile(), "rw")) {
            out.write(header(number, salt));
            disk.force(out);
        }
        AtomicMove.replace(temp, file);
        disk.directorySync.force(root);
        return new PackSegment(number, file, salt);
    }

    static PackSegment open(Path file) throws IOException {
        Matcher name = NAME.matcher(file.getFileName().toString());
        byte[] header;
        try (InputStream in = Files.newInputStream(file)) {
            header = in.readNBytes(HEADER_SIZE);
        }
        long salt = ByteBuffer.wrap(Arrays.copyOf(header, HEADER_SIZE)).getLong(8);
        if (!name.matches() || !Arrays.equals(header, header(Integer.parseInt(name.group(1)), salt))) {
            throw new IOException(file + " is damaged or not a segment of a PackStorage");
        }
        return new PackSegment(Integer.parseInt(name.group(1)), file, salt);
    }

    /**
     * All segments in a root, in no particular order.
     */
    static List<Path> files(Path root) throws IOException {
        List<Path> segments = new ArrayList<>();
        try (DirectoryStream<Path> files = Files.newDirectoryStream(root,
                file -> NAME.matcher(file.getFileName().toString()).matches())) {
            for (Path file : files) {
                segments.add(file);
            }
        }
        return segments;
    }

    Path list() {
        return file.resolveSibling(file.getFileName().toString().replace(".pack", ".idx"));
    }

    /**
     * The entries, in their order: those in the list, which are known to be on the disk, and then those that are whole.
     * A commit counts only if its content does.
     */
    Entries entries() throws IOException {
        Tail tail = new Tail();
        List<PackEntry> entries = tail.next(false);
        return new Entries(entries, tail.last == null);
    }

    /**
     * The reader of a segment that may still be written: every call gives the entries added since the last one.
     */
    final class Tail {

        /** Only the offsets of staged files can be needed by later commits. */
        private final Set<Integer> staged = new HashSet<>();
        private int offset = HEADER_SIZE;
        /** Listed entries have already been forced to disk. Only an unlisted append can be withdrawn. */
        private PackEntry last;
        /** The writer's list may still know what was skipped, once the segment is full. */
        private boolean skipped;
        private boolean shortEnd;
        /** The length of the list when it was read, in bytes. */
        private long known;

        /**
         * The writer can finish the list after it has made the next segment visible. Asked before every read, so the list
         * itself, which can have megabytes, is not read for that.
         */
        boolean listGrew() throws IOException {
            return listLength() > known;
        }

        boolean needsList() {
            return skipped || shortEnd;
        }

        /**
         * Reads the entries that are whole. The one at the end may still be written, so the next call begins with it.
         *
         * @param sealed whether nothing is added any more
         * @return {@code null} if the index must be made anew: the last entry was withdrawn, and the older version can be
         * in another segment, or the list of a sealed segment may know a damaged entry
         */
        List<PackEntry> next(boolean sealed) throws IOException {
            List<PackEntry> entries = new ArrayList<>();
            if (offset == HEADER_SIZE) {
                // Before the list is read: if it grows in between, it is read once more.
                known = listLength();
                entries.addAll(listed());
                entries.forEach(this::remember);
            }
            int listed = entries.size();
            int end = listed == 0 ? offset : entries.get(listed - 1).end();
            try (FileChannel channel = FileChannel.open(file, StandardOpenOption.READ)) {
                // Limit this pass before checking the last header. An append withdrawn after the check must
                // not be passed over on the way to a later one.
                long limit = channel.size();
                if (last != null) {
                    InputStream header = Channels.newInputStream(channel.position(last.offset()));
                    if (last.end() > limit || !last.equals(PackEntry.decode(header.readNBytes(PackEntry.HEADER_SIZE),
                            last.offset(), salt))) {
                        return null;
                    }
                }
                if (end != limit) {
                    read(channel, input(channel, end), end, limit, entries);
                }
                if (entries.size() > listed) {
                    last = entries.get(entries.size() - 1);
                    end = last.end();
                }
                // Not before everything is read: a call that failed is repeated.
                offset = end;
                shortEnd = end != limit;
                return sealed && needsList() ? null : entries;
            }
        }

        /**
         * Entries are written one after another, so one that is damaged though a whole one follows below the limit is not
         * being written any more, and is passed over.
         */
        void read(FileChannel channel, InputStream in, int from, long limit, List<PackEntry> entries) throws IOException {
            int position = from;
            int damagedFrom = from;
            boolean retried = false;
            while (true) {
                in.mark(Integer.MAX_VALUE);
                PackEntry entry = PackEntry.decode(in.readNBytes(PackEntry.HEADER_SIZE), position, salt);
                if (entry != null && entry.end() > limit) {
                    return;
                }
                if (entry != null && isWhole(entry, in, staged)) {
                    if (damagedFrom < position) {
                        // A buffered header can belong to a withdrawn append and the rest to its replacements.
                        // Now that a whole entry follows, read the gap once more from the disk.
                        if (!retried) {
                            in = input(channel, damagedFrom);
                            position = damagedFrom;
                            retried = true;
                            continue;
                        }
                        skipped = true;
                        LOG.warn("The segment {} is damaged from byte {} to {}: a file saved there is lost, or an older "
                                + "version of it is back", file, damagedFrom, position);
                    }
                    retried = false;
                    entries.add(entry);
                    remember(entry);
                    position = entry.end();
                    damagedFrom = position;
                } else {
                    in.reset();
                    if (in.readNBytes(8).length < 8) {
                        return;
                    }
                    position += 8;
                }
            }
        }

        private InputStream input(FileChannel channel, int position) throws IOException {
            return new BufferedInputStream(Channels.newInputStream(channel.position(position)));
        }

        private void remember(PackEntry entry) {
            if (entry.kind() == PackEntry.Kind.STAGED) {
                staged.add(entry.offset());
            }
        }
    }

    private boolean isWhole(PackEntry entry, InputStream in, Set<Integer> staged) throws IOException {
        int size = entry.end() - entry.offset() - PackEntry.HEADER_SIZE;
        byte[] content = in.readNBytes(size);
        if (entry.kind().hasContent()) {
            return content.length == size && entry.isContent(Arrays.copyOf(content, entry.length()));
        }
        return entry.kind() != PackEntry.Kind.COMMIT || entry.targetSegment() != number
                || staged.contains(entry.targetOffset());
    }

    private long listLength() throws IOException {
        try {
            return Files.size(list());
        } catch (NoSuchFileException e) {
            return 0;
        }
    }

    /**
     * The entries in the list up to the first damaged one, or to the end of the segment: in a copy made while the storage
     * was in use the list may be newer than the segment.
     */
    private List<PackEntry> listed() throws IOException {
        byte[] list;
        try {
            list = Files.readAllBytes(list());
        } catch (NoSuchFileException e) {
            return List.of();
        }
        long size = Files.size(file);
        List<PackEntry> entries = new ArrayList<>();
        for (int i = 0; ; i += PackEntry.HEADER_SIZE) {
            // Zeros after the end, which are no entry.
            byte[] header = Arrays.copyOfRange(list, i, i + PackEntry.HEADER_SIZE);
            PackEntry entry = PackEntry.decode(header, ByteBuffer.wrap(header).getInt(16), salt);
            if (entry == null) {
                break;
            }
            if (entry.end() > size) {
                LOG.warn("The segment {} ends before its list does: what was saved after byte {} is missing", file,
                        entry.offset());
                break;
            }
            entries.add(entry);
        }
        return entries;
    }

    void writeList(List<PackEntry> entries) throws IOException {
        ByteArrayOutputStream list = new ByteArrayOutputStream();
        for (PackEntry entry : entries) {
            list.write(entry.encode(salt));
        }
        Files.write(list(), list.toByteArray());
    }
}
