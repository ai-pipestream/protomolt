package ai.protomolt.proto.sources;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;

/**
 * Reads string literals of {@code .proto} text as the bytes {@code protoc} gives them, which Wire's
 * parser does not: it decodes the escape for one byte and the letter with that code point to the
 * same character, and drops the backslash of any escape it does not know, the Unicode ones included.
 */
abstract class LiteralScanner extends ProtoScanner {

    private static final int UNICODE_END = 0x10FFFF;

    /** Path of the source, for error messages. */
    final String path;

    LiteralScanner(String path, String text) {
        super(text);
        this.path = path;
    }

    /**
     * Reads the literal whose opening quote is at {@link #pos} and moves past it. The closing quote
     * must be there.
     *
     * @throws ProtoCompilationException if it is one {@code protoc} refuses: with an escape that is
     *     cut short or does not exist, or with a line break or null character in it
     */
    final void readLiteral(ByteArrayOutputStream out) throws ProtoCompilationException {
        char quote = text.charAt(pos++);
        int plain = pos;
        while (text.charAt(pos) != quote) {
            char c = text.charAt(pos);
            if (c == '\\') {
                writeUtf8(plain, out);
                readEscape(out);
                plain = pos;
            } else if (endsLiteral(c)) {
                throw invalid(c == '\n' ? "Line break" : "Null character", pos);
            } else if (Character.isSurrogate(c)) {
                if (!Character.isSurrogatePair(c, text.charAt(pos + 1))) {
                    throw invalid("Half of a surrogate pair", pos); // it has no UTF-8 form
                }
                pos += 2;
            } else {
                pos++;
            }
        }
        writeUtf8(plain, out);
        pos++;
    }

    /** Whether a raw character may not stand in a literal. */
    static boolean endsLiteral(char c) {
        return c == '\n' || c == '\0';
    }

    private void writeUtf8(int start, ByteArrayOutputStream out) {
        out.writeBytes(text.substring(start, pos).getBytes(StandardCharsets.UTF_8));
    }

    /** Decodes the escape whose backslash is at {@link #pos} and moves past it. */
    private void readEscape(ByteArrayOutputStream out) throws ProtoCompilationException {
        int start = pos++;
        char c = text.charAt(pos);
        if (digit(c, 8) >= 0) {
            out.write(readDigits(8, 3)); // protoc keeps the low byte of \400 and above
            return;
        }
        pos++;
        switch (c) {
            case 'x', 'X' -> out.write(readHexByte(start));
            case 'u' -> writeCodePoint(readUnicode(start, 4), out);
            case 'U' -> writeCodePoint(readUnicode(start, 8), out);
            case 'a' -> out.write(0x07);
            case 'b' -> out.write('\b');
            case 'f' -> out.write('\f');
            case 'n' -> out.write('\n');
            case 'r' -> out.write('\r');
            case 't' -> out.write('\t');
            case 'v' -> out.write(0x0B);
            case '\\', '\'', '"', '?' -> out.write(c);
            default -> throw invalidEscape(start);
        }
    }

    private int readHexByte(int start) throws ProtoCompilationException {
        int first = pos;
        int value = readDigits(16, 2);
        if (pos == first) {
            throw invalidEscape(start);
        }
        return value;
    }

    private int readUnicode(int start, int digits) throws ProtoCompilationException {
        int first = pos;
        int value = readDigits(16, digits);
        if (pos - first != digits || value < 0 || value > UNICODE_END) {
            throw invalidEscape(start);
        }
        if (value >= 0xD800 && value <= 0xDBFF && text.startsWith("\\u", pos)) {
            int next = pos;
            pos += 2;
            int low = readDigits(16, 4);
            if (pos - next == 6 && low >= 0xDC00 && low <= 0xDFFF) {
                return Character.toCodePoint((char) value, (char) low);
            }
            pos = next;
        }
        return value;
    }

    /** Reads up to {@code limit} digits; the value is 0 when there is none. */
    private int readDigits(int radix, int limit) {
        int value = 0;
        for (int end = pos + limit; pos < end && digit(text.charAt(pos), radix) >= 0; pos++) {
            value = value * radix + digit(text.charAt(pos), radix);
        }
        return value;
    }

    /** Writes UTF-8, and like {@code protoc} three bytes for half of a surrogate pair. */
    private static void writeCodePoint(int codePoint, ByteArrayOutputStream out) {
        if (codePoint >= Character.MIN_SURROGATE && codePoint <= Character.MAX_SURROGATE) {
            out.write(0xE0 | codePoint >> 12);
            out.write(0x80 | codePoint >> 6 & 0x3F);
            out.write(0x80 | codePoint & 0x3F);
        } else {
            out.writeBytes(Character.toString(codePoint).getBytes(StandardCharsets.UTF_8));
        }
    }

    private ProtoCompilationException invalidEscape(int start) {
        return invalid("Invalid escape sequence", start);
    }

    private ProtoCompilationException invalid(String what, int start) {
        int line = 1;
        int lineStart = 0;
        for (int feed = text.indexOf('\n'); feed >= 0 && feed < start; feed = text.indexOf('\n', lineStart)) {
            line++;
            lineStart = feed + 1;
        }
        return new ProtoCompilationException(what + " in the string literal at " + path
                + ":" + line + ":" + (start - lineStart + 1));
    }

    /** Escapes bytes as {@code protoc} writes them into {@code default_value}. */
    static String escape(byte[] bytes) {
        StringBuilder out = new StringBuilder(bytes.length);
        for (byte b : bytes) {
            int c = b & 0xFF;
            switch (c) {
                case '\n' -> out.append("\\n");
                case '\r' -> out.append("\\r");
                case '\t' -> out.append("\\t");
                case '"', '\'', '\\' -> out.append('\\').append((char) c);
                default -> {
                    if (c >= 0x20 && c < 0x7F) {
                        out.append((char) c);
                    } else {
                        out.append('\\').append((char) ('0' + (c >> 6)))
                                .append((char) ('0' + (c >> 3 & 7))).append((char) ('0' + (c & 7)));
                    }
                }
            }
        }
        return out.toString();
    }
}
