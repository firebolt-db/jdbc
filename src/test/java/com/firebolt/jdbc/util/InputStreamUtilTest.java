package com.firebolt.jdbc.util;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class InputStreamUtilTest {

    @Test
    void shouldReadAllBytes() throws IOException {
        String initialString = "text";
        InputStream targetStream = new ByteArrayInputStream(initialString.getBytes());
        InputStreamUtil.readAllBytes(targetStream);
        assertEquals(-1, targetStream.read());
    }

    @Test
    void shouldNotThrowExceptionIfStreamIsNull() {
        assertDoesNotThrow(() -> InputStreamUtil.readAllBytes(null));
    }

    @Test
    void shouldThrowExceptionOfStreamAndNotReadAgain() throws IOException {
        IOException broken = new IOException("broken");
        InputStream stream = mock(InputStream.class, CALLS_REAL_METHODS);
        // The stream ends at some point, so that a caller that keeps reading doesn't hang.
        doThrow(broken, broken, broken).doReturn(-1).when(stream).read();

        assertSame(broken, assertThrows(IOException.class, () -> InputStreamUtil.readAllBytes(stream)));

        verify(stream).read();
    }

    @ParameterizedTest
    @CsvSource(value = {
            "hello,5,hello",
            "hello,6,hello",
            "hello,42,hello",
            "hello,4,hell",
            "hello,1,h",
            "hello,0,''",
    })
    void read(String in, int length, String expected) throws IOException {
        assertEquals(expected, InputStreamUtil.read(new StringReader(in), length));
    }
}