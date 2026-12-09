package com.nanolaba.filestorage;

import java.io.Serializable;

/**
 * What a save read from its input: the number of bytes and their SHA-256. {@link IStorage#save},
 * {@link IStorage#write} and {@link StagedSave#getResult()} return it.
 */
public class SaveResult implements Serializable {

    private static final long serialVersionUID = 1L;

    /** The number of bytes read from the input. */
    private final long bytesSaved;
    /** Their SHA-256 in lowercase hex, or {@code null} if it was not computed. */
    private final String sha256;

    /**
     * A result without a hash, for a storage that doesn't compute one.
     *
     * @param bytesSaved the number of bytes read from the input
     */
    public SaveResult(long bytesSaved) {
        this(bytesSaved, null);
    }

    /**
     * A result with the hash of the input.
     *
     * @param bytesSaved the number of bytes read from the input
     * @param sha256     their SHA-256 in lowercase hex, or {@code null} if it was not computed
     */
    public SaveResult(long bytesSaved, String sha256) {
        this.bytesSaved = bytesSaved;
        this.sha256 = sha256;
    }

    /**
     * The number of bytes read from the input: the size of the content as it was given, not of what the storage
     * keeps on disk, which a {@link com.nanolaba.filestorage.gzip.GzipProxyStorage} compresses.
     *
     * @return the number of bytes read from the input
     */
    public long getBytesSaved() {
        return bytesSaved;
    }

    /**
     * The SHA-256 of the bytes read from the input, in lowercase hex: the hash of the content as it was given, not
     * of what the storage keeps on disk. Computed as the input is read, so it costs no second pass; keep it next to
     * the size to check the file later or to prove which content was saved. {@code null} from storages outside this
     * library that don't compute it.
     *
     * @return the hash in lowercase hex, or {@code null}
     */
    public String getSha256() {
        return sha256;
    }
}
