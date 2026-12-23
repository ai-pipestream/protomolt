package ai.protomolt.proto.sources;

import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

/**
 * Strict RFC 8259 character-by-character JSON parser for {@link ImportMap} documents.
 *
 * <p>Uses zero regular expressions and rejects unknown fields, duplicate keys, blank keys or
 * paths, invalid SHA-256 hex digests, unescaped control characters, unpaired UTF-16 surrogates,
 * trailing commas, and trailing tokens after the root JSON object.</p>
 */
final class ImportMapJsonParser {

    private static final String FIELD_IMPORTS = "imports";
    private static final String FIELD_PATH = "path";
    private static final String FIELD_SHA256 = "sha256";
    private static final int UNICODE_ESCAPE_DIGITS = 4;
    private static final char MIN_PRINTABLE_CHAR = 0x20;

    private final String text;
    private final int length;
    private int pos;

    private ImportMapJsonParser(String text) {
        this.text = Objects.requireNonNull(text, "text");
        this.length = text.length();
        this.pos = 0;
    }

    static void parseInto(String json, ImportMap.Builder builder) {
        Objects.requireNonNull(json, "json");
        Objects.requireNonNull(builder, "builder");
        ImportMapJsonParser parser = new ImportMapJsonParser(json);
        parser.parseRoot(builder);
    }

    private void parseRoot(ImportMap.Builder builder) {
        skipWhitespace();
        if (pos >= length) {
            throw new ImportMapException("Import map JSON must not be empty");
        }
        expect('{', "Expected JSON object at root of import map");
        skipWhitespace();
        boolean sawImports = false;
        if (peek() != '}') {
            while (true) {
                String fieldName = readRequiredFieldName("import map root");
                expectColon("after field '" + fieldName + "'");
                if (!FIELD_IMPORTS.equals(fieldName)) {
                    throw new ImportMapException("Unknown field in import map: '" + fieldName + "'");
                }
                if (sawImports) {
                    throw new ImportMapException("Duplicate field in import map: '" + FIELD_IMPORTS + "'");
                }
                sawImports = true;
                parseImportsObject(builder);
                skipWhitespace();
                if (tryConsume(',')) {
                    skipWhitespace();
                    if (peek() == '}') {
                        throw error("Trailing comma is not allowed in import map root object");
                    }
                    continue;
                }
                break;
            }
        }
        expect('}', "Expected '}' closing import map root object");
        skipWhitespace();
        if (pos < length) {
            throw error("Unexpected trailing content after import map root object");
        }
        if (!sawImports) {
            throw new ImportMapException("Missing required '" + FIELD_IMPORTS + "' object in import map");
        }
    }

    private void parseImportsObject(ImportMap.Builder builder) {
        skipWhitespace();
        expect('{', "Expected JSON object for '" + FIELD_IMPORTS + "'");
        skipWhitespace();
        if (tryConsume('}')) {
            return;
        }
        Set<String> seenKeys = new HashSet<>();
        while (true) {
            String importKey = readRequiredString("Expected quoted import key in '" + FIELD_IMPORTS + "'");
            if (!seenKeys.add(importKey)) {
                throw new ImportMapException("Duplicate import key in import map: '" + importKey + "'");
            }
            expectColon("after import key '" + importKey + "'");
            parseEntryValue(importKey, builder);
            skipWhitespace();
            if (tryConsume(',')) {
                skipWhitespace();
                if (peek() == '}') {
                    throw error("Trailing comma is not allowed in '" + FIELD_IMPORTS + "' object");
                }
                continue;
            }
            break;
        }
        expect('}', "Expected '}' closing '" + FIELD_IMPORTS + "' object");
    }

    private void parseEntryValue(String importKey, ImportMap.Builder builder) {
        skipWhitespace();
        int next = peek();
        if (next == '"') {
            String rawPath = readString();
            builder.put(importKey, rawPath);
            return;
        }
        if (next == '{') {
            parseEntryObject(importKey, builder);
            return;
        }
        throw error("Expected object or path string for import key '" + importKey + "'");
    }

    private void parseEntryObject(String importKey, ImportMap.Builder builder) {
        expect('{', "Expected '{' starting entry for '" + importKey + "'");
        skipWhitespace();
        String rawPath = null;
        String sha256 = null;
        boolean sawPath = false;
        boolean sawSha256 = false;
        if (peek() != '}') {
            while (true) {
                String field = readRequiredFieldName("entry for '" + importKey + "'");
                expectColon("after field '" + field + "' in entry for '" + importKey + "'");
                skipWhitespace();
                if (FIELD_PATH.equals(field)) {
                    if (sawPath) {
                        throw new ImportMapException(
                                "Duplicate field '" + FIELD_PATH + "' in import map entry for '" + importKey + "'");
                    }
                    sawPath = true;
                    rawPath = readRequiredString(
                            "Expected string value for '" + FIELD_PATH + "' in entry for '" + importKey + "'");
                } else if (FIELD_SHA256.equals(field)) {
                    if (sawSha256) {
                        throw new ImportMapException(
                                "Duplicate field '" + FIELD_SHA256 + "' in import map entry for '" + importKey + "'");
                    }
                    sawSha256 = true;
                    sha256 = readRequiredString(
                            "Expected string value for '" + FIELD_SHA256 + "' in entry for '" + importKey + "'");
                } else {
                    throw new ImportMapException(
                            "Unknown field '" + field + "' in import map entry for '" + importKey + "'");
                }
                skipWhitespace();
                if (tryConsume(',')) {
                    skipWhitespace();
                    if (peek() == '}') {
                        throw error("Trailing comma is not allowed in entry for '" + importKey + "'");
                    }
                    continue;
                }
                break;
            }
        }
        expect('}', "Expected '}' closing entry for '" + importKey + "'");
        if (!sawPath) {
            throw new ImportMapException(
                    "Missing required '" + FIELD_PATH + "' field in import map entry for '" + importKey + "'");
        }
        if (sawSha256) {
            builder.put(importKey, rawPath, sha256);
        } else {
            builder.put(importKey, rawPath);
        }
    }

    private String readRequiredFieldName(String context) {
        skipWhitespace();
        if (peek() != '"') {
            throw error("Expected quoted field name in " + context);
        }
        return readString();
    }

    private String readRequiredString(String failureMessage) {
        skipWhitespace();
        if (peek() != '"') {
            throw error(failureMessage);
        }
        return readString();
    }

    private void expectColon(String context) {
        skipWhitespace();
        expect(':', "Expected ':' " + context);
    }

    private String readString() {
        expect('"', "Expected '\"'");
        StringBuilder out = new StringBuilder();
        while (pos < length) {
            char c = text.charAt(pos++);
            if (c == '"') {
                return out.toString();
            }
            if (c == '\\') {
                appendEscaped(out);
                continue;
            }
            if (Character.isHighSurrogate(c)) {
                if (pos >= length || !Character.isLowSurrogate(text.charAt(pos))) {
                    throw error("Unpaired UTF-16 high surrogate in JSON string");
                }
                out.append(c).append(text.charAt(pos++));
                continue;
            }
            if (Character.isLowSurrogate(c)) {
                throw error("Unpaired UTF-16 low surrogate in JSON string");
            }
            if (c < MIN_PRINTABLE_CHAR) {
                throw error("Unescaped control character in JSON string");
            }
            out.append(c);
        }
        throw error("Unterminated JSON string");
    }

    private void appendEscaped(StringBuilder out) {
        if (pos >= length) {
            throw error("Unterminated escape sequence in JSON string");
        }
        char esc = text.charAt(pos++);
        switch (esc) {
            case '"', '\\', '/' -> out.append(esc);
            case 'b' -> out.append('\b');
            case 'f' -> out.append('\f');
            case 'n' -> out.append('\n');
            case 'r' -> out.append('\r');
            case 't' -> out.append('\t');
            case 'u' -> appendUnicodeEscape(out);
            default -> throw error("Invalid escape sequence '\\" + esc + "' in JSON string");
        }
    }

    private void appendUnicodeEscape(StringBuilder out) {
        char unit = readHexQuad();
        if (Character.isLowSurrogate(unit)) {
            throw error("Unpaired UTF-16 low surrogate in JSON string");
        }
        if (Character.isHighSurrogate(unit)) {
            if (pos + 1 >= length || text.charAt(pos) != '\\' || text.charAt(pos + 1) != 'u') {
                throw error("Unpaired UTF-16 high surrogate in JSON string");
            }
            pos += 2;
            char low = readHexQuad();
            if (!Character.isLowSurrogate(low)) {
                throw error("Expected UTF-16 low surrogate following high surrogate in JSON string");
            }
            out.append(unit).append(low);
            return;
        }
        out.append(unit);
    }

    private char readHexQuad() {
        if (pos + UNICODE_ESCAPE_DIGITS > length) {
            throw error("Truncated '\\u' escape sequence in JSON string");
        }
        int value = 0;
        for (int i = 0; i < UNICODE_ESCAPE_DIGITS; i++) {
            char c = text.charAt(pos++);
            int digit = hexDigit(c);
            if (digit < 0) {
                throw error("Invalid hex digit '" + c + "' in '\\u' escape sequence");
            }
            value = (value << 4) | digit;
        }
        return (char) value;
    }

    private static int hexDigit(char c) {
        if (c >= '0' && c <= '9') {
            return c - '0';
        }
        if (c >= 'a' && c <= 'f') {
            return 10 + (c - 'a');
        }
        if (c >= 'A' && c <= 'F') {
            return 10 + (c - 'A');
        }
        return -1;
    }

    private void skipWhitespace() {
        while (pos < length) {
            char c = text.charAt(pos);
            if (c == ' ' || c == '\t' || c == '\n' || c == '\r') {
                pos++;
            } else {
                break;
            }
        }
    }

    private int peek() {
        return pos < length ? text.charAt(pos) : -1;
    }

    private boolean tryConsume(char expected) {
        if (pos < length && text.charAt(pos) == expected) {
            pos++;
            return true;
        }
        return false;
    }

    private void expect(char expected, String message) {
        if (pos >= length || text.charAt(pos) != expected) {
            throw error(message);
        }
        pos++;
    }

    private ImportMapException error(String message) {
        return new ImportMapException(message + " (at offset " + pos + ")");
    }
}
