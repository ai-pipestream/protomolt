package ai.protomolt.proto.sources;

import com.google.protobuf.ByteString;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;

/**
 * Rewrites the string literals of a source so that Wire reads from them what {@code protoc} does.
 *
 * <p>Wire gives the escape for one byte and the letter with that number the same character, and it
 * drops the backslash of an escape it does not know. After the rewrite a literal is plain ASCII,
 * with an octal escape for every other byte, and each character Wire reads stands for one byte.
 * {@link #bytes} and {@link #text} give the value back.</p>
 *
 * <p>The path of an import stays as it is, because Wire looks the file up by it. Comments and line
 * breaks between literals stay too, so a message from Wire still names the right line.</p>
 */
final class LiteralStaging extends LiteralScanner {

    private final StringBuilder out = new StringBuilder();
    /** Offset of the first character that is not in {@link #out} yet. */
    private int copied;

    private LiteralStaging(String path, String text) {
        super(path, text);
    }

    /**
     * Rewrites every source of {@code sources}.
     *
     * @throws ProtoCompilationException if a literal holds an escape that {@code protoc} refuses
     */
    static ProtoSourceSet stage(ProtoSourceSet sources) throws ProtoCompilationException {
        ProtoSourceSet.Builder staged = ProtoSourceSet.builder();
        for (ProtoSource source : sources.sources()) {
            String text = new LiteralStaging(source.path(), source.content()).stage();
            staged.add(source.path(), text, source.origin());
        }
        return staged.build();
    }

    private String stage() throws ProtoCompilationException {
        if (isPlain(0, text.length())) {
            return text;
        }
        boolean inImport = false;
        while (true) {
            skipGap();
            if (pos >= text.length()) {
                break;
            }
            char c = text.charAt(pos);
            if (isQuote(c)) {
                int start = pos;
                if (!readWireLiteral(null)) {
                    break; // Wire reports the missing quote
                }
                if (!inImport && !isPlain(start + 1, pos - 1)) {
                    pos = start;
                    rewriteLiteral();
                }
            } else if (isWordPart(c)) {
                int start = pos;
                while (pos < text.length() && isWordPart(text.charAt(pos))) {
                    pos++;
                }
                inImport = isWord(start, "import") || inImport && (isWord(start, "public") || isWord(start, "weak"));
            } else {
                inImport = false;
                pos++;
            }
        }
        return copied == 0 ? text : out.append(text, copied, text.length()).toString();
    }

    private void rewriteLiteral() throws ProtoCompilationException {
        out.append(text, copied, pos).append('"');
        ByteArrayOutputStream value = new ByteArrayOutputStream();
        readLiteral(value);
        out.append(escape(value.toByteArray())).append('"');
        copied = pos;
    }

    /** Whether the characters from {@code start} to {@code end} mean the same to Wire and {@code protoc}. */
    private boolean isPlain(int start, int end) {
        for (int i = start; i < end; i++) {
            char c = text.charAt(i);
            if (c == '\\' || c >= 0x80) {
                return false;
            }
        }
        return true;
    }

    private boolean isWord(int start, String word) {
        return pos - start == word.length() && text.startsWith(word, start);
    }

    private static boolean isWordPart(char c) {
        return c == '_' || digit(c, 36) >= 0;
    }

    /** The bytes of a literal that Wire read from a rewritten source. */
    static ByteString bytes(String literal) {
        return ByteString.copyFrom(literal, StandardCharsets.ISO_8859_1);
    }

    /** The text of a literal that Wire read from a rewritten source. */
    static String text(String literal, String context) throws OptionEncodingException {
        ByteString bytes = bytes(literal);
        if (!bytes.isValidUtf8()) {
            throw new OptionEncodingException(context + ": the text is not valid UTF-8");
        }
        return bytes.toStringUtf8();
    }
}
