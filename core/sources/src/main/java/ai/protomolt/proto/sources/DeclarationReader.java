package ai.protomolt.proto.sources;

import com.squareup.wire.schema.Location;
import com.squareup.wire.schema.internal.parser.EnumElement;
import com.squareup.wire.schema.internal.parser.FieldElement;
import com.squareup.wire.schema.internal.parser.MessageElement;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import com.squareup.wire.schema.internal.parser.ProtoParser;
import com.squareup.wire.schema.internal.parser.ReservedElement;
import com.squareup.wire.schema.internal.parser.TypeElement;

import java.io.ByteArrayOutputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Reads from the source text what Wire's parser loses of a declaration: the literal an option of a
 * field holds, whether that option is a custom one of the same name, and whether a reserved range
 * was written with {@code max}.
 *
 * <p>The source must have parsed, so every literal, comment and option list here is complete.</p>
 */
final class DeclarationReader extends LiteralScanner {

    private final ProtoFileElement parsed;
    /** Offset of the first character of each line. */
    private final int[] lineStarts;
    /** Whether the positions Wire reports are wrong, see {@link #locateDeclarations}; null when not known yet. */
    private Boolean linesDrift;
    /** Offset of each declaration by the position Wire reports for it, if that position is wrong. */
    private Map<Location, Integer> offsets;
    /** Whether the last {@link #seek} passed a custom option of the name it looked for. */
    private boolean custom;

    /**
     * @param path source path, for error messages
     * @param text source text
     * @param parsed what Wire parsed from {@code text}
     */
    DeclarationReader(String path, String text, ProtoFileElement parsed) {
        super(path, text);
        this.parsed = parsed;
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
     * Moves to the value of an option of {@code field}. A custom option of that name, written
     * {@code (default)}, is another option.
     *
     * @param option {@code default} or {@code json_name}
     * @param wireValue the value Wire gives the option, not null
     * @return whether the field declares the option; if not, Wire took the custom one for it
     * @throws ProtoCompilationException if the source and what Wire parsed do not agree
     */
    boolean seek(FieldElement field, String option, String wireValue) throws ProtoCompilationException {
        pos = offsetOf(field.getLocation());
        while (skipGapToChar() && text.charAt(pos) != '[' && text.charAt(pos) != ';') {
            pos++;
        }
        pos++;
        int value = -1;
        custom = false;
        int depth = 0;
        boolean optionStart = true;
        while (skipGapToChar()) {
            char c = text.charAt(pos);
            if (isQuote(c) && readWireLiteral(null)) {
                optionStart = false;
                continue;
            }
            if (optionStart && text.startsWith(option, pos)) {
                pos += option.length();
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
            if (optionStart && c == '(') {
                pos++;
                skipGap();
                custom |= atNameInParentheses(option);
                depth++;
                optionStart = false;
                continue;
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
        // With a custom option of the same name, Wire's value may be the one of either.
        if (!custom && (value < 0 || atLiteral() && !wireText().equals(wireValue))) {
            throw new ProtoCompilationException("Failed to find the " + option + " of field "
                    + field.getName() + " in " + path);
        }
        return value >= 0;
    }

    private boolean atNameInParentheses(String name) {
        if (!text.startsWith(name, pos)) {
            return false;
        }
        int start = pos;
        pos += name.length();
        skipGap();
        boolean closed = text.charAt(pos) == ')';
        pos = start;
        return closed;
    }

    /** Whether {@link #seek} passed a custom option of the same name, which Wire then loses. */
    boolean passedCustomOption() {
        return custom;
    }

    /** Whether a {@code reserved} statement holds a range that ends at the word {@code max}. */
    boolean endsAtMax(ReservedElement reserved) throws ProtoCompilationException {
        pos = offsetOf(reserved.getLocation());
        while (skipGapToChar() && text.charAt(pos) != ';') {
            if (isQuote(text.charAt(pos)) && readWireLiteral(null)) {
                continue;
            }
            if (text.startsWith("max", pos)) {
                return true;
            }
            pos++;
        }
        return false;
    }

    /** The literal at {@link #pos} as Wire decodes it; the position does not change. */
    private String wireText() {
        int start = pos;
        StringBuilder out = new StringBuilder();
        while (isQuote(text.charAt(pos)) && readWireLiteral(out)) {
            skipGap();
        }
        pos = start;
        return out.toString();
    }

    private int offsetOf(Location reported) throws ProtoCompilationException {
        if (linesDrift == null) {
            linesDrift = findDrift();
            offsets = linesDrift ? locateDeclarations() : Map.of();
        }
        if (!linesDrift) {
            return offsetAt(reported);
        }
        Integer offset = offsets.get(reported);
        if (offset == null) {
            throw new ProtoCompilationException("Failed to find the declaration at " + reported);
        }
        return offset;
    }

    /**
     * Finds where each declaration stands in a source whose lines Wire miscounts: it starts a new
     * line for a line feed that an escape decodes to, and none for one in a comment behind a
     * declaration. So Wire also parses a copy without comments and without such escapes, in which
     * every character that is left stands where it stands in the source.
     */
    private Map<Location, Integer> locateDeclarations() throws ProtoCompilationException {
        ProtoFileElement plain;
        try {
            plain = ProtoParser.Companion.parse(parsed.getLocation(), withoutCommentsAndLineFeedEscapes());
        } catch (RuntimeException e) {
            throw new ProtoCompilationException("Failed to locate the declarations of " + path, e);
        }
        List<Location> reported = declarationsOf(parsed);
        List<Location> located = declarationsOf(plain);
        if (reported.size() != located.size()) {
            throw new ProtoCompilationException("Failed to locate the declarations of " + path);
        }
        Map<Location, Integer> found = HashMap.newHashMap(reported.size());
        for (int i = 0; i < reported.size(); i++) {
            found.put(reported.get(i), offsetAt(located.get(i)));
        }
        return found;
    }

    private int offsetAt(Location real) {
        return lineStarts[real.getLine() - 1] + real.getColumn() - 1;
    }

    private boolean findDrift() {
        if (text.indexOf('\\') < 0 && text.indexOf("/*") < 0) {
            return false;
        }
        StringBuilder decoded = new StringBuilder();
        pos = 0;
        while (pos < text.length()) {
            int start = pos;
            if (skipGap()) {
                int comment = text.indexOf('*', start, pos);
                if (comment >= 0 && text.indexOf('\n', comment, pos) >= 0) {
                    return true;
                }
            } else if (isQuote(text.charAt(pos)) && readWireLiteral(decoded)) {
                if (decoded.indexOf("\n") >= 0) {
                    return true;
                }
                decoded.setLength(0);
            } else {
                pos++;
            }
        }
        return false;
    }

    private String withoutCommentsAndLineFeedEscapes() {
        StringBuilder copy = new StringBuilder(text);
        StringBuilder decoded = new StringBuilder();
        pos = 0;
        while (pos < text.length()) {
            int start = pos;
            decoded.setLength(0);
            if (skipGap()) {
                for (int i = start; i < pos; i++) {
                    if (text.charAt(i) != '\n') {
                        copy.setCharAt(i, ' ');
                    }
                }
            } else if (isQuote(text.charAt(pos)) && readWireLiteral(decoded)) {
                if (decoded.indexOf("\n") >= 0) {
                    maskEscapes(copy, start + 1, pos - 1);
                }
            } else {
                pos++;
            }
        }
        return copy.toString();
    }

    private void maskEscapes(StringBuilder copy, int start, int end) {
        for (int i = start; i < end; i++) {
            if (text.charAt(i) == '\\') {
                copy.setCharAt(i++, 'x');
                if (text.charAt(i) != '\n') {
                    copy.setCharAt(i, 'x');
                }
            }
        }
    }

    /** Every field and reserved statement of an enum, in the same order for two files of the same structure. */
    private static List<Location> declarationsOf(ProtoFileElement file) {
        List<Location> found = new ArrayList<>();
        file.getTypes().forEach(type -> addDeclarations(type, found));
        file.getExtendDeclarations().forEach(extend -> addFields(extend.getFields(), found));
        return found;
    }

    private static void addDeclarations(TypeElement type, List<Location> found) {
        if (type instanceof EnumElement enumType) {
            enumType.getReserveds().forEach(reserved -> found.add(reserved.getLocation()));
        } else if (type instanceof MessageElement message) {
            addFields(message.getFields(), found);
            message.getOneOfs().forEach(oneOf -> {
                addFields(oneOf.getFields(), found);
                oneOf.getGroups().forEach(group -> addFields(group.getFields(), found));
            });
            message.getGroups().forEach(group -> addFields(group.getFields(), found));
            message.getExtendDeclarations().forEach(extend -> addFields(extend.getFields(), found));
        }
        type.getNestedTypes().forEach(nested -> addDeclarations(nested, found));
    }

    private static void addFields(List<FieldElement> fields, List<Location> found) {
        fields.forEach(field -> found.add(field.getLocation()));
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
    byte[] readLiterals() throws ProtoCompilationException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        do {
            readLiteral(out);
            skipGap();
        } while (isQuote(text.charAt(pos)));
        return out.toByteArray();
    }

    private boolean skipGapToChar() {
        skipGap();
        return pos < text.length();
    }
}
