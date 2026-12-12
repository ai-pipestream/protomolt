package ai.protomolt.proto.repo.accession.external;

import ai.protomolt.proto.formats.Formats;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Character-scanner validators (zero regex) for external display URLs, operator labels,
 * non-secret text fields, and free-text credential-material detection.
 */
final class ExternalTextSanitizers {

    private static final int MIN_DISPLAY_URL_LENGTH = 8;
    private static final int MAX_DISPLAY_URL_LENGTH = 2048;
    private static final int MAX_LABEL_ENTRIES = 64;
    private static final int MAX_LABEL_KEY_LENGTH = 128;
    private static final int MAX_LABEL_VALUE_LENGTH = 512;
    private static final int MIN_AUTH_TOKEN_LENGTH = 8;
    private static final int MIN_PORT = 1;
    private static final int MAX_PORT = 65535;
    private static final String HTTPS_SCHEME = "https://";
    private static final String HTTP_SCHEME = "http://";
    private static final String PEM_BEGIN_PREFIX = "-----begin ";

    private static final Set<String> FORBIDDEN_URL_QUERY_KEYS = Set.of(
            "access_token",
            "bearer",
            "token",
            "id_token",
            "api_key",
            "apikey",
            "client_secret",
            "password",
            "secret",
            "sig",
            "x-amz-signature",
            "x-amz-credential",
            "x-goog-signature");

    private static final Set<String> FORBIDDEN_LABEL_KEY_FRAGMENTS = Set.of(
            "secret",
            "token",
            "password",
            "passwd",
            "bearer",
            "apikey",
            "api_key",
            "api-key",
            "private_key",
            "private-key",
            "credential");

    private ExternalTextSanitizers() {
    }

    /**
     * Validates an optional non-authoritative {@code display_url} using deterministic
     * character scans, rejecting non-http(s) schemes, whitespace or control characters,
     * embedded {@code @} userinfo credentials, and secret or bearer query keys.
     */
    static void validateDisplayUrl(String rawUrl) {
        if (rawUrl == null
                || rawUrl.length() < MIN_DISPLAY_URL_LENGTH
                || rawUrl.length() > MAX_DISPLAY_URL_LENGTH) {
            throw new IllegalArgumentException("displayUrl must be 8..2048 characters");
        }
        for (int i = 0; i < rawUrl.length(); i++) {
            char ch = rawUrl.charAt(i);
            if (ch <= 0x20 || ch == 0x7F) {
                throw new IllegalArgumentException(
                        "displayUrl must not contain whitespace or control characters");
            }
        }
        int authorityStart = resolveDisplayUrlAuthorityStart(rawUrl);
        int authorityEnd = findAuthorityEnd(rawUrl, authorityStart);
        String authority = rawUrl.substring(authorityStart, authorityEnd);
        if (authority.isEmpty()) {
            throw new IllegalArgumentException("displayUrl must specify a host");
        }
        if (rawUrl.indexOf('@') >= 0) {
            throw new IllegalArgumentException(
                    "displayUrl must not contain '@' userinfo or embedded credentials");
        }
        validateAuthorityHostAndPort(authority);
        validateUrlQueryAndFragment(rawUrl, authorityEnd);
    }

    private static int resolveDisplayUrlAuthorityStart(String rawUrl) {
        if (rawUrl.startsWith(HTTPS_SCHEME)) {
            return HTTPS_SCHEME.length();
        }
        if (rawUrl.startsWith(HTTP_SCHEME)) {
            return HTTP_SCHEME.length();
        }
        throw new IllegalArgumentException("displayUrl must use http:// or https://");
    }

    private static int findAuthorityEnd(String rawUrl, int authorityStart) {
        for (int i = authorityStart; i < rawUrl.length(); i++) {
            char ch = rawUrl.charAt(i);
            if (ch == '/' || ch == '?' || ch == '#') {
                return i;
            }
        }
        return rawUrl.length();
    }

    private static void validateUrlQueryAndFragment(String rawUrl, int authorityEnd) {
        int fragmentStart = rawUrl.indexOf('#', authorityEnd);
        int beforeFragment = fragmentStart >= 0 ? fragmentStart : rawUrl.length();
        int queryStart = rawUrl.indexOf('?', authorityEnd);
        if (queryStart >= 0 && queryStart < beforeFragment) {
            validateQueryParameters(rawUrl, queryStart + 1, beforeFragment);
        }
        if (fragmentStart >= 0) {
            // A fragment carries tokens as readily as a query does (OAuth implicit replies,
            // single-page routes), either as the whole fragment or after a '?' inside it.
            validateQueryParameters(rawUrl, fragmentStart + 1, rawUrl.length());
            int routeQuery = rawUrl.indexOf('?', fragmentStart + 1);
            if (routeQuery >= 0) {
                validateQueryParameters(rawUrl, routeQuery + 1, rawUrl.length());
            }
        }
    }

    /**
     * Validates operator labels and non-secret binding text fields so secret keys,
     * bearer tokens, and credentialed URLs are never persisted in binding snapshots.
     */
    static void validateNonSecretLabels(Map<String, String> labels) {
        if (labels == null || labels.isEmpty()) {
            return;
        }
        if (labels.size() > MAX_LABEL_ENTRIES) {
            throw new IllegalArgumentException("labels must contain at most 64 entries");
        }
        for (Map.Entry<String, String> entry : labels.entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue();
            if (key == null
                    || key.isEmpty()
                    || key.length() > MAX_LABEL_KEY_LENGTH
                    || !Formats.isPathSafeName(key)) {
                throw new IllegalArgumentException("Invalid label key: " + key);
            }
            String lowerKey = key.toLowerCase(Locale.ROOT);
            for (String forbidden : FORBIDDEN_LABEL_KEY_FRAGMENTS) {
                if (lowerKey.contains(forbidden)) {
                    throw new IllegalArgumentException(
                            "Secret-bearing label key is forbidden: " + key);
                }
            }
            requireNonSecretText(value, "labels." + key, MAX_LABEL_VALUE_LENGTH);
        }
    }

    /**
     * Rejects strings that carry NUL characters, bearer or basic auth prefixes, PEM headers,
     * or credentialed URLs ({@code ://} with {@code @} or forbidden query keys).
     */
    static void requireNonSecretText(String text, String fieldName, int maxLength) {
        if (text == null) {
            throw new IllegalArgumentException(fieldName + " must not be null");
        }
        if (text.length() > maxLength) {
            throw new IllegalArgumentException(
                    fieldName + " exceeds max length " + maxLength);
        }
        if (text.indexOf('\0') >= 0) {
            throw new IllegalArgumentException(fieldName + " must not contain NUL bytes");
        }
        String trimmedLower = text.trim().toLowerCase(Locale.ROOT);
        if (trimmedLower.startsWith("bearer ")
                || trimmedLower.startsWith("basic ")
                || trimmedLower.startsWith(PEM_BEGIN_PREFIX)) {
            throw new IllegalArgumentException(
                    fieldName + " must not contain credential or key material");
        }
        int schemeSep = text.indexOf("://");
        if (schemeSep >= 0) {
            if (text.indexOf('@', schemeSep + 3) >= 0) {
                throw new IllegalArgumentException(
                        fieldName + " must not contain a URL with embedded credentials");
            }
            int qIndex = text.indexOf('?', schemeSep + 3);
            if (qIndex >= 0) {
                int hashIndex = text.indexOf('#', qIndex + 1);
                int end = hashIndex >= 0 ? hashIndex : text.length();
                validateQueryParameters(text, qIndex + 1, end);
            }
        }
        // The checks above look at where the text starts and at one URL's query. A credential
        // can sit anywhere in free text: in a fragment, after a route, or mid-sentence.
        if (containsCredentialMaterial(text)) {
            throw new IllegalArgumentException(
                    fieldName + " must not contain credential or key material");
        }
    }

    private static void validateAuthorityHostAndPort(String authority) {
        String host;
        String portText = null;
        if (authority.charAt(0) == '[') {
            int closeBracket = authority.indexOf(']');
            if (closeBracket <= 1) {
                throw new IllegalArgumentException("Malformed IPv6 host in displayUrl");
            }
            host = authority.substring(1, closeBracket);
            if (closeBracket + 1 < authority.length()) {
                if (authority.charAt(closeBracket + 1) != ':') {
                    throw new IllegalArgumentException("Malformed authority in displayUrl");
                }
                portText = authority.substring(closeBracket + 2);
            }
        } else {
            int colon = authority.indexOf(':');
            if (colon >= 0) {
                if (authority.indexOf(':', colon + 1) >= 0) {
                    throw new IllegalArgumentException("Unbracketed IPv6 host in displayUrl");
                }
                host = authority.substring(0, colon);
                portText = authority.substring(colon + 1);
            } else {
                host = authority;
            }
        }
        validateHostCharacters(host);
        if (portText != null) {
            validatePortDigits(portText);
        }
    }

    private static void validateHostCharacters(String host) {
        if (host.isEmpty()) {
            throw new IllegalArgumentException("displayUrl host must not be empty");
        }
        for (int i = 0; i < host.length(); i++) {
            char ch = host.charAt(i);
            boolean validHostChar = (ch >= 'a' && ch <= 'z')
                    || (ch >= 'A' && ch <= 'Z')
                    || (ch >= '0' && ch <= '9')
                    || ch == '.'
                    || ch == '-'
                    || ch == ':';
            if (!validHostChar) {
                throw new IllegalArgumentException(
                        "Invalid character in displayUrl host: " + ch);
            }
        }
    }

    private static void validatePortDigits(String portText) {
        if (portText.isEmpty() || portText.length() > 5) {
            throw new IllegalArgumentException("Invalid port in displayUrl");
        }
        int port = 0;
        for (int i = 0; i < portText.length(); i++) {
            char digit = portText.charAt(i);
            if (digit < '0' || digit > '9') {
                throw new IllegalArgumentException("Non-numeric port in displayUrl");
            }
            port = (port * 10) + (digit - '0');
        }
        if (port < MIN_PORT || port > MAX_PORT) {
            throw new IllegalArgumentException("Port out of range in displayUrl");
        }
    }

    private static void validateQueryParameters(String raw, int start, int end) {
        int pos = start;
        while (pos <= end) {
            int amp = raw.indexOf('&', pos);
            int paramEnd = (amp < 0 || amp > end) ? end : amp;
            if (paramEnd > pos) {
                int eq = raw.indexOf('=', pos);
                int keyEnd = (eq < 0 || eq > paramEnd) ? paramEnd : eq;
                String key = percentDecodeAsciiKey(raw.substring(pos, keyEnd))
                        .toLowerCase(Locale.ROOT);
                if (FORBIDDEN_URL_QUERY_KEYS.contains(key)) {
                    throw new IllegalArgumentException(
                            "Forbidden credential/token query parameter in URL: " + key);
                }
                if (keyEnd < paramEnd && isCredentialMaterial(raw.substring(keyEnd + 1, paramEnd))) {
                    throw new IllegalArgumentException(
                            "Credential material in the value of URL parameter: " + key);
                }
            }
            if (amp < 0 || amp >= end) {
                break;
            }
            pos = amp + 1;
        }
    }

    /**
     * Recognizes a parameter value that is itself a credential, whatever its key is called:
     * an HTTP {@code Bearer} or {@code Basic} authorization value, a PEM block, or a compact
     * JWT. This catches the plain cases; it cannot prove a value is not a secret.
     */
    static boolean isCredentialMaterial(String rawValue) {
        String value = percentDecodeAsciiKey(rawValue.replace('+', ' '));
        String lower = value.toLowerCase(Locale.ROOT);
        if (lower.contains(PEM_BEGIN_PREFIX)) {
            return true;
        }
        for (String scheme : List.of("bearer ", "basic ")) {
            // A scheme word followed by one token with no further spaces: an Authorization value.
            if (lower.startsWith(scheme)) {
                String token = value.substring(scheme.length());
                if (!token.isEmpty() && token.indexOf(' ') < 0 && token.length() >= MIN_AUTH_TOKEN_LENGTH) {
                    return true;
                }
            }
        }
        return looksLikeCompactJwt(value);
    }

    /**
     * Whether free text, such as an error message from a provider or the transport, carries
     * something that reads as a credential: an Authorization value ({@code Bearer} or
     * {@code Basic} followed by a token), a PEM block, a compact JWT, a URL with userinfo, or
     * a {@code key=value} pair under a credential key name. Used to keep such text out of
     * anything that is stored; it recognizes the plain cases and cannot prove absence.
     */
    static boolean containsCredentialMaterial(String text) {
        if (text == null || text.isEmpty()) {
            return false;
        }
        if (text.toLowerCase(Locale.ROOT).contains(PEM_BEGIN_PREFIX)) {
            return true;
        }
        String previous = "";
        int start = 0;
        for (int i = 0; i <= text.length(); i++) {
            if (i < text.length() && !Character.isWhitespace(text.charAt(i))) {
                continue;
            }
            if (i > start) {
                String word = text.substring(start, i);
                if (isCredentialWord(previous, word)) {
                    return true;
                }
                previous = word;
            }
            start = i + 1;
        }
        return false;
    }

    private static boolean isCredentialWord(String previousWord, String word) {
        String scheme = previousWord.toLowerCase(Locale.ROOT);
        if ((scheme.equals("bearer") || scheme.equals("basic")
                        || scheme.endsWith(":bearer") || scheme.endsWith(":basic"))
                && word.length() >= MIN_AUTH_TOKEN_LENGTH) {
            // Any word of token length after an authorization scheme, letters-only included:
            // a message such as "basic validation" is withheld too, which costs a diagnostic
            // and never a credential.
            return true;
        }
        if (looksLikeCompactJwt(trimPunctuation(word))) {
            return true;
        }
        int schemeSep = word.indexOf("://");
        if (schemeSep >= 0 && word.indexOf('@', schemeSep + 3) >= 0) {
            return true;
        }
        // key=value, alone or inside a URL query or fragment.
        int from = 0;
        while (from < word.length()) {
            int eq = word.indexOf('=', from);
            if (eq < 0) {
                break;
            }
            int keyStart = eq;
            while (keyStart > 0 && isKeyChar(word.charAt(keyStart - 1))) {
                keyStart--;
            }
            String key = word.substring(keyStart, eq).toLowerCase(Locale.ROOT);
            if (FORBIDDEN_URL_QUERY_KEYS.contains(key) && eq + 1 < word.length()) {
                return true;
            }
            from = eq + 1;
        }
        return false;
    }

    private static boolean isKeyChar(char ch) {
        return (ch < 0x80 && Character.isLetterOrDigit(ch)) || ch == '_' || ch == '-';
    }

    private static String trimPunctuation(String word) {
        int start = 0;
        int end = word.length();
        while (start < end && !isKeyChar(word.charAt(start))) {
            start++;
        }
        while (end > start && !isKeyChar(word.charAt(end - 1)) && word.charAt(end - 1) != '.') {
            end--;
        }
        while (end > start && word.charAt(end - 1) == '.') {
            end--;
        }
        return word.substring(start, end);
    }

    /** Three dot-separated base64url segments, the first beginning as an encoded JSON object. */
    private static boolean looksLikeCompactJwt(String value) {
        if (!value.startsWith("eyJ")) {
            return false;
        }
        int segments = 1;
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            if (ch == '.') {
                segments++;
            } else if (!(Character.isLetterOrDigit(ch) && ch < 0x80) && ch != '-' && ch != '_') {
                return false;
            }
        }
        return segments == 3;
    }

    private static String percentDecodeAsciiKey(String key) {
        if (key.indexOf('%') < 0) {
            return key;
        }
        StringBuilder out = new StringBuilder(key.length());
        int i = 0;
        while (i < key.length()) {
            char ch = key.charAt(i);
            if (ch == '%' && i + 2 < key.length()) {
                int hi = Character.digit(key.charAt(i + 1), 16);
                int lo = Character.digit(key.charAt(i + 2), 16);
                if (hi >= 0 && lo >= 0) {
                    out.append((char) ((hi << 4) | lo));
                    i += 3;
                    continue;
                }
            }
            out.append(ch);
            i++;
        }
        return out.toString();
    }
}
