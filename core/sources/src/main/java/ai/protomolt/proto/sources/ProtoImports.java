package ai.protomolt.proto.sources;

import okio.Path;

import java.util.ArrayList;
import java.util.List;

/**
 * Extracts {@code import} statements from {@code .proto} source text without a full parse.
 *
 * <p>This is a lexical scan used for dependency ordering, reachability and import-map lookups;
 * the authoritative check remains compilation ({@link ProtoSourceCompiler}). It reads an import
 * the way the compiler does: the path may be single- or double-quoted, hold escapes, or be
 * split into adjacent literals, and the statement may start anywhere a statement can. An import
 * the compiler accepts and this scan misses would leave a locked import-map entry unchecked.
 * Line ({@code //}) and block ({@code /* *&#47;}) comments read as whitespace and other string
 * literals are skipped whole, so an import inside either is ignored; {@code import public} and
 * {@code import weak} are treated as plain imports.</p>
 *
 * <p>The scan is linear in the length of the text: the search for a missing comment terminator
 * or closing quote runs once, not once per opener.</p>
 */
public final class ProtoImports {

    private final String text;
    private final boolean includeWeak;
    private final List<String> imports = new ArrayList<>();
    private int pos;
    /** Set once a comment has no terminator; every later opener is then plain text as well. */
    private boolean commentsExhausted;
    /** Set once a literal has no closing quote; later quotes are then plain text. */
    private boolean literalsExhausted;

    private ProtoImports(String text, boolean includeWeak) {
        this.text = text;
        this.includeWeak = includeWeak;
    }

    /**
     * Returns the import paths declared by the given {@code .proto} source, in order, as the
     * author spelled them after decoding string escapes.
     */
    public static List<String> of(String protoContent) {
        return new ProtoImports(protoContent, true).scan();
    }

    /**
     * Package-private variant of {@link #of(String)} that omits {@code import weak} declarations,
     * used when checking whether any required external imports remain unresolved.
     */
    static List<String> nonWeakImportsOf(String protoContent) {
        return new ProtoImports(protoContent, false).scan();
    }

    /**
     * Returns the path the compiler looks up for an authored import string. Wire reads a
     * relative import through {@code okio.Path}, which collapses repeated slashes and drops
     * {@code .} segments, so {@code google//protobuf/any.proto} and
     * {@code google/protobuf/any.proto} name the same file. An IRI is kept verbatim.
     *
     * @param authored import string as returned by {@link #of(String)}
     * @return source-set, import-map and compiler lookup key
     */
    public static String lookupPath(String authored) {
        return authored.contains(IriProtoSourceLinker.IRI_AUTHORITY_PREFIX)
                ? authored
                : wirePath(authored);
    }

    /** The string Wire's parser reports for an authored import. */
    static String wirePath(String authored) {
        return Path.get(authored).toString().replace('\\', '/');
    }

    private List<String> scan() {
        boolean statementStart = true;
        while (true) {
            int gapStart = pos;
            skipGap();
            statementStart |= crossesLineBreak(gapStart, pos);
            if (pos >= text.length()) {
                return List.copyOf(imports);
            }
            char c = text.charAt(pos);
            if (statementStart && c == 'i' && readImport()) {
                continue; // past the ';', so still at a statement start
            }
            if (isQuote(c) && !literalsExhausted) {
                if (readLiteral(null)) {
                    statementStart = false;
                    continue;
                }
                literalsExhausted = true;
            }
            statementStart = c == ';' || c == '}';
            pos++;
        }
    }

    /**
     * Reads the import statement at {@link #pos}. On success the position moves past the
     * terminating {@code ;}; otherwise it is left unchanged and the result is {@code false}.
     */
    private boolean readImport() {
        int start = pos;
        if (!text.startsWith("import", start)) {
            return false;
        }
        pos += "import".length();
        boolean separated = skipGap();
        boolean weak = false;
        if (separated && text.startsWith("public", pos)) {
            pos += "public".length();
            skipGap();
        } else if (separated && text.startsWith("weak", pos)) {
            pos += "weak".length();
            weak = true;
            skipGap();
        }
        StringBuilder path = new StringBuilder();
        if (literalsExhausted || !readString(path) || path.isEmpty()
                || pos >= text.length() || text.charAt(pos) != ';') {
            pos = start;
            return false;
        }
        pos++;
        if (!weak || includeWeak) {
            imports.add(path.toString());
        }
        return true;
    }

    /** Reads one or more adjacent literals, which concatenate, and the gap after the last. */
    private boolean readString(StringBuilder out) {
        if (pos >= text.length() || !isQuote(text.charAt(pos))) {
            return false;
        }
        while (pos < text.length() && isQuote(text.charAt(pos))) {
            if (!readLiteral(out)) {
                literalsExhausted = true;
                return false;
            }
            skipGap();
        }
        return true;
    }

    /**
     * Reads the literal whose opening quote is at {@link #pos}, appending its decoded text to
     * {@code out} unless that is {@code null}. Leaves the position unchanged when the closing
     * quote is missing.
     */
    private boolean readLiteral(StringBuilder out) {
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
                i = readEscape(i, out);
            } else if (out != null) {
                out.append(c);
            }
        }
        return false;
    }

    /** Decodes the escape whose character after the backslash is at {@code i}. */
    private int readEscape(int i, StringBuilder out) {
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

    /** The value of an ASCII digit, or -1; {@link Character#digit(char, int)} knows other scripts too. */
    private static int digit(char c, int radix) {
        return c < 0x80 ? Character.digit(c, radix) : -1;
    }

    private static void append(StringBuilder out, char c) {
        if (out != null) {
            out.append(c);
        }
    }

    /** Skips whitespace and comments; returns whether there was any. */
    private boolean skipGap() {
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

    private boolean crossesLineBreak(int start, int end) {
        for (int i = start; i < end; i++) {
            if (isLineBreak(text.charAt(i))) {
                return true;
            }
        }
        return false;
    }

    private static boolean isLineBreak(char c) {
        return c == '\n' || c == '\r';
    }

    private static boolean isQuote(char c) {
        return c == '"' || c == '\'';
    }

    /** Space, tab, line feed, vertical tab, form feed, carriage return. */
    private static boolean isWhitespace(char c) {
        return c == ' ' || c == '\t' || c == '\n' || c == '\u000B' || c == '\f' || c == '\r';
    }
}
