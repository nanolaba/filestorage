package com.nanolaba.filestorage;

import java.io.Serializable;

public class SaveResult implements Serializable {

    private static final long serialVersionUID = 1L;

    private final long bytesSaved;
    private final String sha256;

    public SaveResult(long bytesSaved) {
        this(bytesSaved, null);
    }

    public SaveResult(long bytesSaved, String sha256) {
        this.bytesSaved = bytesSaved;
        this.sha256 = sha256;
    }

    public long getBytesSaved() {
        return bytesSaved;
    }

    /**
     * The SHA-256 of the bytes read from the input, in lowercase hex: the hash of the content as it was given, not
     * of what the storage keeps on disk. Computed as the input is read, so it costs no second pass; keep it next to
     * the size to check the file later or to prove which content was saved. {@code null} from storages outside this
     * library that don't compute it.
     */
    public String getSha256() {
        return sha256;
    }
}
