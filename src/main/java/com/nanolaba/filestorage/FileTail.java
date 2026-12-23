package com.nanolaba.filestorage;

/**
 * The end of a stored file, from {@link IStorage#readTail}.
 *
 * @param fileSize the size of the whole file in bytes
 * @param bytes    the last bytes of the file: as many as were asked for, or the whole file if it is shorter
 */
public record FileTail(long fileSize, byte[] bytes) {
}
