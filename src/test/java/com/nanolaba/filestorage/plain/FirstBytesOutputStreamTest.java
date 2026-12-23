package com.nanolaba.filestorage.plain;

import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;

class FirstBytesOutputStreamTest {

    @Test
    void itKeepsTheFirstBytesOnly() throws IOException {
        FirstBytesOutputStream out = new FirstBytesOutputStream(5);

        out.write(new byte[]{9, 1, 2, 9}, 1, 2);
        assertArrayEquals(new byte[]{1, 2}, out.toByteArray());

        out.write(3);
        out.write(new byte[]{4, 5, 6, 7});
        out.write(8);
        out.write(new byte[]{9});

        assertArrayEquals(new byte[]{1, 2, 3, 4, 5}, out.toByteArray());
    }
}
