package ai.protomolt.proto.delegation.receipt;

import java.util.List;

/**
 * Character-level credential and secret scrubber for delegation work-record prose and
 * diagnostic messages.
 *
 * <p>Uses explicit character scans without regular expressions so accidental bearer
 * tokens, basic-auth headers, PEM private-key blocks, raw API token prefixes, and secret
 * key-value assignments never enter portable signed work records or surfaced errors.
 */
final class ReceiptSecretHygiene {

    static final String REDACTED_PLACEHOLDER = "[REDACTED]";

    private static final String PEM_BEGIN = "-----BEGIN ";
    private static final String PEM_PRIVATE_MARKER = "PRIVATE KEY-----";
    private static final String PEM_END_PREFIX = "-----END ";

    private static final List<String> AUTH_SCHEMES = List.of("bearer", "basic");

    private static final List<String> SECRET_KEYS = List.of(
            "protomolt_api_token",
            "protomolt_mcp_token",
            "protomolt_task_console_token",
            "protomolt_transcript_key",
            "protomolt_receipt_key",
            "openai_api_key",
            "anthropic_api_key",
            "moonshot_api_key",
            "kimi_api_key",
            "authorization",
            "x-api-key",
            "x_api_key",
            "api-key",
            "api_key",
            "apikey",
            "api-token",
            "api_token",
            "apitoken",
            "access_token",
            "access-token",
            "refresh_token",
            "refresh-token",
            "client_secret",
            "client-secret",
            "private_key",
            "private-key",
            "secret_key",
            "secret-key",
            "password",
            "passwd");

    private static final List<String> TOKEN_PREFIXES = List.of(
            "github_pat_",
            "sk-ant-",
            "sk-proj-",
            "sk-live-",
            "sk-test-",
            "sk-",
            "ghp_",
            "gho_",
            "ghu_",
            "ghs_",
            "ghr_",
            "glpat-",
            "xoxb-",
            "xoxp-",
            "AKIA");

    private ReceiptSecretHygiene() {
    }

    /**
     * Replaces recognized credential patterns in {@code input} with {@link #REDACTED_PLACEHOLDER}
     * while leaving ordinary review and lifecycle prose intact.
     */
    static String scrub(String input) {
        if (input == null || input.isEmpty()) {
            return "";
        }
        String withoutPem = scrubPemPrivateKeys(input);
        StringBuilder out = new StringBuilder(withoutPem.length());
        int index = 0;
        int length = withoutPem.length();
        while (index < length) {
            int pemReplaced = matchAuthScheme(withoutPem, index, out);
            if (pemReplaced > index) {
                index = pemReplaced;
                continue;
            }
            int kvReplaced = matchSecretAssignment(withoutPem, index, out);
            if (kvReplaced > index) {
                index = kvReplaced;
                continue;
            }
            int prefixReplaced = matchTokenPrefix(withoutPem, index, out);
            if (prefixReplaced > index) {
                index = prefixReplaced;
                continue;
            }
            out.append(withoutPem.charAt(index));
            index++;
        }
        return out.toString();
    }

    /**
     * Truncates {@code value} to at most {@code maxCodePoints} Unicode code points without
     * splitting surrogate pairs.
     */
    static String boundedCodePoints(String value, int maxCodePoints) {
        if (value == null || value.isEmpty() || maxCodePoints <= 0) {
            return "";
        }
        int totalCodePoints = value.codePointCount(0, value.length());
        if (totalCodePoints <= maxCodePoints) {
            return value;
        }
        int endIndex = value.offsetByCodePoints(0, maxCodePoints);
        return value.substring(0, endIndex);
    }

    private static String scrubPemPrivateKeys(String input) {
        int start = input.indexOf(PEM_BEGIN);
        if (start < 0) {
            return input;
        }
        StringBuilder out = new StringBuilder(input.length());
        int cursor = 0;
        while (start >= 0) {
            int headerEnd = input.indexOf("-----", start + PEM_BEGIN.length());
            if (headerEnd < 0) {
                break;
            }
            int markerEnd = headerEnd + 5;
            String header = input.substring(start, markerEnd);
            if (!header.endsWith(PEM_PRIVATE_MARKER)) {
                out.append(input, cursor, markerEnd);
                cursor = markerEnd;
                start = input.indexOf(PEM_BEGIN, cursor);
                continue;
            }
            out.append(input, cursor, start).append(REDACTED_PLACEHOLDER);
            int endBlock = input.indexOf(PEM_END_PREFIX, markerEnd);
            if (endBlock < 0) {
                return out.toString();
            }
            int endTail = input.indexOf("-----", endBlock + PEM_END_PREFIX.length());
            cursor = endTail < 0 ? input.length() : endTail + 5;
            start = input.indexOf(PEM_BEGIN, cursor);
        }
        out.append(input, cursor, input.length());
        return out.toString();
    }

    private static int matchAuthScheme(String text, int index, StringBuilder out) {
        if (!isWordBoundaryBefore(text, index)) {
            return -1;
        }
        for (String scheme : AUTH_SCHEMES) {
            int schemeEnd = index + scheme.length();
            if (schemeEnd < text.length()
                    && text.regionMatches(true, index, scheme, 0, scheme.length())
                    && isHorizontalSpace(text.charAt(schemeEnd))) {
                int valueStart = skipHorizontalSpace(text, schemeEnd);
                int valueEnd = scanTokenValue(text, valueStart);
                if (valueEnd - valueStart >= 6) {
                    out.append(text, index, valueStart).append(REDACTED_PLACEHOLDER);
                    return valueEnd;
                }
            }
        }
        return -1;
    }

    private static int matchSecretAssignment(String text, int index, StringBuilder out) {
        if (!isWordBoundaryBefore(text, index)) {
            return -1;
        }
        for (String key : SECRET_KEYS) {
            int keyEnd = index + key.length();
            if (keyEnd >= text.length()
                    || !text.regionMatches(true, index, key, 0, key.length())
                    || isKeyContinuation(text.charAt(keyEnd))) {
                continue;
            }
            int sep = skipHorizontalSpace(text, keyEnd);
            if (sep >= text.length() || (text.charAt(sep) != '=' && text.charAt(sep) != ':')) {
                continue;
            }
            int valueStart = skipHorizontalSpace(text, sep + 1);
            if (valueStart >= text.length()) {
                continue;
            }
            for (String scheme : AUTH_SCHEMES) {
                if (text.regionMatches(true, valueStart, scheme, 0, scheme.length())
                        && valueStart + scheme.length() < text.length()
                        && isHorizontalSpace(text.charAt(valueStart + scheme.length()))) {
                    valueStart = skipHorizontalSpace(text, valueStart + scheme.length());
                    break;
                }
            }
            int valueEnd = scanAssignedSecret(text, valueStart);
            if (valueEnd > valueStart) {
                out.append(text, index, valueStart).append(REDACTED_PLACEHOLDER);
                return valueEnd;
            }
        }
        return -1;
    }

    private static int matchTokenPrefix(String text, int index, StringBuilder out) {
        if (!isWordBoundaryBefore(text, index)) {
            return -1;
        }
        for (String prefix : TOKEN_PREFIXES) {
            boolean caseSensitive = "AKIA".equals(prefix);
            if (index + prefix.length() < text.length()
                    && text.regionMatches(!caseSensitive, index, prefix, 0, prefix.length())) {
                int end = scanTokenValue(text, index + prefix.length());
                if (end - (index + prefix.length()) >= 10) {
                    out.append(REDACTED_PLACEHOLDER);
                    return end;
                }
            }
        }
        return -1;
    }

    private static boolean isWordBoundaryBefore(String text, int index) {
        if (index == 0) {
            return true;
        }
        char prev = text.charAt(index - 1);
        return !Character.isLetterOrDigit(prev) && prev != '_';
    }

    private static boolean isKeyContinuation(char c) {
        return Character.isLetterOrDigit(c) || c == '_' || c == '-';
    }

    private static boolean isHorizontalSpace(char c) {
        return c == ' ' || c == '\t';
    }

    private static int skipHorizontalSpace(String text, int from) {
        int i = from;
        while (i < text.length() && isHorizontalSpace(text.charAt(i))) {
            i++;
        }
        return i;
    }

    private static int scanTokenValue(String text, int from) {
        int i = from;
        while (i < text.length()) {
            char c = text.charAt(i);
            if (Character.isLetterOrDigit(c) || c == '_' || c == '-' || c == '.'
                    || c == '+' || c == '/' || c == '=') {
                i++;
            } else {
                break;
            }
        }
        while (i > from && (text.charAt(i - 1) == '.' || text.charAt(i - 1) == '-')) {
            i--;
        }
        return i;
    }

    private static int scanAssignedSecret(String text, int from) {
        char first = text.charAt(from);
        if (first == '"' || first == '\'') {
            int close = text.indexOf(first, from + 1);
            return close > from + 1 ? close + 1 : -1;
        }
        int end = from;
        while (end < text.length()) {
            char c = text.charAt(end);
            if (Character.isWhitespace(c) || c == ',' || c == ';' || c == ')' || c == ']'
                    || c == '}' || c == '"' || c == '\'') {
                break;
            }
            end++;
        }
        return end;
    }
}
