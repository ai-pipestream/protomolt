package ai.protomolt.proto.sources;

/**
 * A position in {@code .proto} source text that moves over whitespace and comments the way Wire's
 * parser does.
 */
abstract class ProtoScanner {

    final String text;
    int pos;
    /** Set once a comment has no terminator; every later opener is then plain text as well. */
    private boolean commentsExhausted;

    ProtoScanner(String text) {
        this.text = text;
    }

    /** Skips whitespace and comments; returns whether there was any. */
    final boolean skipGap() {
        int start = pos;
        int length = text.length();
        while (pos < length) {
            char c = text.charAt(pos);
            if (isWhitespace(c)) {
                pos++;
            } else if (c == '/' && text.startsWith("//", pos)) {
                skipLineComment();
            } else if (c != '/' || commentsExhausted || !text.startsWith("/*", pos)) {
                break;
            } else {
                int close = text.indexOf("*/", pos + 2);
                if (close < 0) {
                    commentsExhausted = true;
                    break;
                }
                pos = close + 2;
            }
        }
        return pos > start;
    }

    /**
     * Skips a line comment, stopping at (and not consuming) the closing line feed. A carriage
     * return alone does not end it for the compiler, so what follows one is still comment.
     */
    private void skipLineComment() {
        int close = text.indexOf('\n', pos);
        pos = close < 0 ? text.length() : close;
    }

    /**
     * Reads the literal whose opening quote is at {@link #pos}, appending its text as Wire
     * decodes it to {@code out} unless that is {@code null}. Leaves the position unchanged when the closing
     * quote is missing.
     */
    final boolean readWireLiteral(StringBuilder out) {
        int length = text.length();
        char quote = text.charAt(pos);
        int i = pos + 1;
        while (i < length) {
            char c = text.charAt(i++);
            if (c == quote) {
                pos = i;
                return true;
            }
            if (c == '\\' && i < length) {
                i = readWireEscape(i, out);
            } else if (out != null) {
                out.append(c);
            }
        }
        return false;
    }

    /** Decodes like Wire the escape whose character after the backslash is at {@code i}. */
    private int readWireEscape(int i, StringBuilder out) {
        char c = text.charAt(i);
        int radix = c == 'x' || c == 'X' ? 16 : 8;
        int digits = radix == 16 ? i + 1 : i;
        int limit = Math.min(text.length(), digits + (radix == 16 ? 2 : 3));
        int end = digits;
        int value = 0;
        while (end < limit && digit(text.charAt(end), radix) >= 0) {
            value = value * radix + digit(text.charAt(end), radix);
            end++;
        }
        if (end > digits) {
            append(out, (char) value);
            return end;
        }
        append(out, switch (c) {
            case 'a' -> '\u0007';
            case 'b' -> '\b';
            case 'f' -> '\f';
            case 'n' -> '\n';
            case 'r' -> '\r';
            case 't' -> '\t';
            case 'v' -> '\u000B';
            default -> c;
        });
        return i + 1;
    }

    private static void append(StringBuilder out, char c) {
        if (out != null) {
            out.append(c);
        }
    }

    static boolean isQuote(char c) {
        return c == '"' || c == '\'';
    }

    /** Space, tab, line feed, vertical tab, form feed, carriage return. */
    private static boolean isWhitespace(char c) {
        return c == ' ' || c == '\t' || c == '\n' || c == '\u000B' || c == '\f' || c == '\r';
    }

    /** The value of an ASCII digit, or -1; {@link Character#digit(char, int)} knows other scripts too. */
    static int digit(char c, int radix) {
        return c < 0x80 ? Character.digit(c, radix) : -1;
    }
}
