package com.nanolaba.filestorage.plain;

/**
 * Where a {@link PackStorage} keeps a file.
 *
 * @param segment the number of the segment, from 1
 * @param offset  where the entry of the file begins in it
 * @param length  the size of the file
 */
record PackLocation(int segment, int offset, int length) {
}
