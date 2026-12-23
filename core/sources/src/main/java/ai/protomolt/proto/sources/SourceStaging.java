package ai.protomolt.proto.sources;

import com.google.protobuf.ByteString;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;

/**
 * Rewrites a source so that Wire reads from it what {@code protoc} does.
 *
 * <ul>
 *   <li><b>String literals.</b> Wire gives the escape for one byte and the letter with that number
 *   the same character, and it drops the backslash of an escape it does not know. After the rewrite
 *   a literal is plain ASCII, with an octal escape for every other byte, and each character Wire
 *   reads stands for one byte. {@link #bytes} and {@link #text} give the value back.</li>
 *   <li><b>Custom options with the name of a known one</b>, see {@link CustomOptionNames}. Wire
 *   takes {@code (default)} for the default of the field. After the rewrite the name is qualified,
 *   so it is no longer the same.</li>
 * </ul>
 *
 * <p>The path of an import stays as it is, because Wire looks the file up by it. Comments and line
 * breaks stay too, so a message from Wire still names the right line.</p>
 */
final class SourceStaging extends LiteralScanner {

    private final CustomOptionNames names;
    private final StringBuilder out = new StringBuilder();
    /** Offset of the first character that is not in {@link #out} yet. */
    private int copied;

    private SourceStaging(ProtoSource source, CustomOptionNames names) {
        super(source.path(), source.content());
        this.names = names;
    }

    /**
     * Rewrites every source of {@code sources}.
     *
     * @throws ProtoCompilationException if a literal is one {@code protoc} refuses
     */
    static ProtoSourceSet stage(ProtoSourceSet sources) throws ProtoCompilationException {
        CustomOptionNames names = new CustomOptionNames(sources);
        ProtoSourceSet.Builder staged = ProtoSourceSet.builder();
        for (ProtoSource source : sources.sources()) {
            staged.add(source.path(), new SourceStaging(source, names).stage(), source.origin());
        }
        return staged.build();
    }

    private String stage() throws ProtoCompilationException {
        boolean statementStart = true;
        boolean inImport = false;
        boolean optionStart = false;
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
                if (!isPlain(start + 1, pos - 1)) {
                    pos = start;
                    String literal = readAsAscii();
                    if (!inImport) {
                        replace(start, literal);
                    }
                }
                statementStart = false;
                optionStart = false;
            } else if (isWordPart(c)) {
                int start = pos;
                skipWord();
                inImport = isWord(start, "import") || inImport && (isWord(start, "public") || isWord(start, "weak"));
                optionStart = statementStart && isWord(start, "option");
                statementStart = false;
            } else {
                if (optionStart && c == '(') {
                    qualifyOptionName();
                } else {
                    pos++;
                }
                inImport = false;
                optionStart = c == '[' || c == ',';
                statementStart = c == ';' || c == '{' || c == '}';
            }
        }
        return copied == 0 ? text : out.append(text, copied, text.length()).toString();
    }

    private String readAsAscii() throws ProtoCompilationException {
        ByteArrayOutputStream value = new ByteArrayOutputStream();
        readLiteral(value);
        return '"' + escape(value.toByteArray()) + '"';
    }

    /** Moves past the parenthesis at {@link #pos} and the name behind it. */
    private void qualifyOptionName() throws ProtoCompilationException {
        pos++;
        skipGap();
        int start = pos;
        boolean absolute = pos < text.length() && text.charAt(pos) == '.';
        if (absolute) {
            pos++;
        }
        int nameStart = pos;
        skipWord();
        String name = text.substring(nameStart, pos);
        if (CustomOptionNames.isKnownToProtoc(name) && pos < text.length() && text.charAt(pos) != '.') {
            replace(start, absolute ? names.qualifyWithoutPackage(name, path) : names.qualify(name, path));
        }
    }

    /** Puts {@code replacement} in the place of the text from {@code start} to {@link #pos}. */
    private void replace(int start, String replacement) {
        out.append(text, copied, start).append(replacement);
        copied = pos;
    }

    /** Whether the characters from {@code start} to {@code end} mean the same to Wire and {@code protoc}. */
    private boolean isPlain(int start, int end) {
        for (int i = start; i < end; i++) {
            char c = text.charAt(i);
            if (c == '\\' || c >= 0x80 || endsLiteral(c)) {
                return false;
            }
        }
        return true;
    }

    private void skipWord() {
        while (pos < text.length() && isWordPart(text.charAt(pos))) {
            pos++;
        }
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
