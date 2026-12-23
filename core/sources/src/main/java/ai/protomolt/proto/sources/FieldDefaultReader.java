package ai.protomolt.proto.sources;

import com.squareup.wire.schema.Location;
import com.squareup.wire.schema.internal.parser.FieldElement;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;

/**
 * Reads the {@code default} of a field from the source text, because Wire's parser loses what the
 * author wrote: it decodes the escape for one byte and the letter with that code point to the same
 * character, and drops the backslash of any escape it does not know, the Unicode ones included.
 * The literal is decoded to the bytes {@code protoc} gives it.
 *
 * <p>The source must have parsed, so every literal, comment and option list here is complete.</p>
 */
final class FieldDefaultReader extends ProtoScanner {

    private static final int UNICODE_END = 0x10FFFF;

    private final String path;
    /** Offset of the first character of each line. Wire counts line feeds only. */
    private final int[] lineStarts;

    FieldDefaultReader(String path, String text) {
        super(text);
        this.path = path;
        this.lineStarts = lineStarts(text);
    }

    private static int[] lineStarts(String text) {
        int[] starts = new int[16];
        int lines = 1;
        for (int feed = text.indexOf('\n'); feed >= 0; feed = text.indexOf('\n', feed + 1)) {
            if (lines == starts.length) {
                starts = Arrays.copyOf(starts, lines * 2);
            }
            starts[lines++] = feed + 1;
        }
        return Arrays.copyOf(starts, lines);
    }

    /**
     * Moves to the value of the {@code default} option of {@code field}. A custom option of that
     * name, written {@code (default)}, is another option.
     *
     * @return whether the field declares a default
     */
    boolean seek(FieldElement field) {
        Location location = field.getLocation();
        pos = lineStarts[location.getLine() - 1] + location.getColumn() - 1;
        while (skipGapToChar() && text.charAt(pos) != '[') {
            if (text.charAt(pos) == ';') {
                return false;
            }
            pos++;
        }
        pos++;
        int value = -1;
        int depth = 0;
        boolean optionStart = true;
        while (skipGapToChar()) {
            char c = text.charAt(pos);
            if (isQuote(c)) {
                skipLiteral();
                optionStart = false;
                continue;
            }
            if (optionStart && text.startsWith("default", pos)) {
                pos += "default".length();
                skipGap();
                if (text.charAt(pos) == '=') {
                    pos++;
                    skipGap();
                    value = pos;
                }
                optionStart = false;
                continue;
            }
            if (c == ']' && depth == 0) {
                break;
            }
            depth += switch (c) {
                case '[', '{', '(' -> 1;
                case ']', '}', ')' -> -1;
                default -> 0;
            };
            optionStart = c == ',' && depth == 0;
            pos++;
        }
        pos = value;
        return value >= 0;
    }

    /** Whether the value found by {@link #seek} is a string literal. */
    boolean atLiteral() {
        return isQuote(text.charAt(pos));
    }

    /**
     * Reads the literal found by {@link #seek}, joining adjacent ones.
     *
     * @throws ProtoCompilationException if it holds an escape that {@code protoc} refuses
     */
    byte[] readLiteral() throws ProtoCompilationException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        do {
            char quote = text.charAt(pos++);
            int plain = pos;
            while (text.charAt(pos) != quote) {
                if (text.charAt(pos) == '\\') {
                    writeUtf8(plain, out);
                    readEscape(out);
                    plain = pos;
                } else {
                    pos++;
                }
            }
            writeUtf8(plain, out);
            pos++;
            skipGap();
        } while (isQuote(text.charAt(pos)));
        return out.toByteArray();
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
            case 'x', 'X' -> out.write(readDigits(16, 2));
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
        int line = Arrays.binarySearch(lineStarts, start);
        line = line >= 0 ? line : -line - 2;
        return new ProtoCompilationException("Invalid escape sequence in the default at " + path
                + ":" + (line + 1) + ":" + (start - lineStarts[line] + 1));
    }

    private void skipLiteral() {
        char quote = text.charAt(pos++);
        while (text.charAt(pos) != quote) {
            pos += text.charAt(pos) == '\\' ? 2 : 1;
        }
        pos++;
    }

    private boolean skipGapToChar() {
        skipGap();
        return pos < text.length();
    }
}
