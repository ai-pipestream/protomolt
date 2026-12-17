package ai.protomolt.proto.grpc.policy;

import java.io.IOException;
import java.net.Socket;
import java.net.URI;
import java.util.List;
import java.util.Map;

/**
 * The response of one hop in {@link OutboundHttpClient}'s redirect loop: returned to the caller
 * through {@link #result}, or dropped through {@link #discard} when the loop follows it.
 */
interface OutboundHttpHop<R> {

    int statusCode();

    Map<String, List<String>> headers();

    R result(URI uri, boolean proxied) throws IOException;

    void discard();

    /** One hop's exchange on a connected socket, which it owns from the call on. */
    @FunctionalInterface
    interface Exchange<R> {
        OutboundHttpHop<R> exchange(Socket active, OutboundHttpWire.WireRequest request)
                throws IOException;
    }

    /** A hop whose response was read whole under the request deadline and message cap. */
    record Buffered(OutboundHttpWire.RawResponse raw) implements OutboundHttpHop<OutboundHttpClient.Response> {
        @Override
        public int statusCode() {
            return raw.statusCode();
        }

        @Override
        public Map<String, List<String>> headers() {
            return raw.headers();
        }

        @Override
        public OutboundHttpClient.Response result(URI uri, boolean proxied) {
            return new OutboundHttpClient.Response(raw.statusCode(), raw.reasonPhrase(), uri,
                    raw.headers(), raw.body(), proxied);
        }

        @Override
        public void discard() {
        }
    }
}
