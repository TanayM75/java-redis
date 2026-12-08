package com.tanay.jredis.protocol;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.Objects;

/**
 * Encodes {@link RespValue} instances into standard RESP2 wire format.
 */
public final class RespEncoder {

    private static final byte[] CRLF = {'\r', '\n'};
    private static final byte[] NULL_BULK_BYTES = "$-1\r\n".getBytes(StandardCharsets.US_ASCII);
    private static final byte[] NULL_ARRAY_BYTES = "*-1\r\n".getBytes(StandardCharsets.US_ASCII);

    private RespEncoder() {
    }

    public static void encode(RespValue value, OutputStream out) throws IOException {
        Objects.requireNonNull(value, "value must not be null");
        Objects.requireNonNull(out, "out must not be null");

        switch (value) {
            case RespValue.SimpleString simple -> {
                out.write('+');
                out.write(simple.value().getBytes(StandardCharsets.UTF_8));
                out.write(CRLF);
            }
            case RespValue.Error err -> {
                out.write('-');
                out.write(err.message().getBytes(StandardCharsets.UTF_8));
                out.write(CRLF);
            }
            case RespValue.IntegerValue num -> {
                out.write(':');
                out.write(Long.toString(num.value()).getBytes(StandardCharsets.US_ASCII));
                out.write(CRLF);
            }
            case RespValue.BulkString bulk -> {
                if (bulk.isNull()) {
                    out.write(NULL_BULK_BYTES);
                } else {
                    byte[] payload = bulk.bytes();
                    out.write('$');
                    out.write(Integer.toString(payload.length).getBytes(StandardCharsets.US_ASCII));
                    out.write(CRLF);
                    out.write(payload);
                    out.write(CRLF);
                }
            }
            case RespValue.Array array -> {
                if (array.isNull()) {
                    out.write(NULL_ARRAY_BYTES);
                } else {
                    var elements = array.elements();
                    out.write('*');
                    out.write(Integer.toString(elements.size()).getBytes(StandardCharsets.US_ASCII));
                    out.write(CRLF);
                    for (RespValue element : elements) {
                        encode(element, out);
                    }
                }
            }
        }
    }

    public static byte[] encodeToBytes(RespValue value) {
        ByteArrayOutputStream baos = new ByteArrayOutputStream(64);
        try {
            encode(value, baos);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return baos.toByteArray();
    }
}
