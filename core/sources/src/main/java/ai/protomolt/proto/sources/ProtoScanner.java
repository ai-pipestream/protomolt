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
