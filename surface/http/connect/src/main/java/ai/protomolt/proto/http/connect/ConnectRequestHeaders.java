package ai.protomolt.proto.http.connect;

import ai.protomolt.proto.authz.RequestHeaders;
import com.sun.net.httpserver.Headers;
import io.grpc.Deadline;
import io.grpc.Status;

import java.util.List;
import java.util.Locale;
import java.util.concurrent.TimeUnit;

/** Interprets the HTTP request headers used for Connect dispatch and caller resolution. */
final class ConnectRequestHeaders {
    private ConnectRequestHeaders() {
    }

    /**
     * Refuses a browser request sent from another site. Browsers stamp {@code Sec-Fetch-Site}
     * on every request; {@code same-origin} is the console calling its own host and
     * {@code none} a user-initiated navigation. Clients that are not browsers send no such
     * header and pass.
     */
    static Status crossSiteRefusal(Headers headers) {
        List<String> sites = headers.get("Sec-Fetch-Site");
        if (sites == null) {
            return null;
        }
        if (sites.size() == 1 && ("same-origin".equals(sites.getFirst()) || "none".equals(sites.getFirst()))) {
            return null;
        }
        return Status.PERMISSION_DENIED.withDescription("cross-site requests are refused");
    }

    /** The protocol version and compression checks; null when the request passes. */
    static Status protocolRefusal(Headers headers, boolean streaming) {
        List<String> versions = headers.get("Connect-Protocol-Version");
        if (versions != null && (versions.size() != 1 || !"1".equals(versions.getFirst().trim()))) {
            return Status.INVALID_ARGUMENT.withDescription("connect-protocol-version must be 1");
        }
        List<String> encodings = headers.get(streaming ? "Connect-Content-Encoding" : "Content-Encoding");
        if (encodings != null && (encodings.size() != 1 || !"identity".equals(encodings.getFirst().trim()))) {
            return Status.UNIMPLEMENTED.withDescription("compressed requests are not accepted;"
                    + " send identity encoding");
        }
        return null;
    }

    /** The deadline named by {@code connect-timeout-ms}, or null when the request names none. */
    static Deadline deadline(Headers headers) {
        List<String> values = headers.get("Connect-Timeout-Ms");
        if (values == null) {
            return null;
        }
        String value = values.size() == 1 ? values.getFirst().trim() : "";
        if (value.isEmpty() || value.length() > 10 || !value.chars().allMatch(c -> c >= '0' && c <= '9')) {
            throw new IllegalArgumentException("connect-timeout-ms must be a positive integer of at most 10 digits");
        }
        long millis = Long.parseLong(value);
        if (millis < 1) {
            throw new IllegalArgumentException("connect-timeout-ms must be a positive integer of at most 10 digits");
        }
        return Deadline.after(millis, TimeUnit.MILLISECONDS);
    }

    static RequestHeaders view(Headers headers) {
        return name -> {
            List<String> values = headers.get(name);
            return values == null ? List.of() : List.copyOf(values);
        };
    }

    static String mediaType(String contentType) {
        if (contentType == null) {
            return null;
        }
        int semicolon = contentType.indexOf(';');
        String base = semicolon < 0 ? contentType : contentType.substring(0, semicolon);
        return base.trim().toLowerCase(Locale.ROOT);
    }
}
