package ai.protomolt.proto.nlp.turboembed;

import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import java.security.cert.Certificate;
import java.security.cert.X509Certificate;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLSession;

/**
 * gRPC {@link ServerInterceptor} that derives caller identity exclusively from the
 * verified mTLS peer X.509 certificate SHA-256 DER fingerprint.
 *
 * <p>Unauthenticated calls (missing TLS session or missing peer certificate) are
 * rejected fail-closed with {@link Status#UNAUTHENTICATED}. Request metadata headers
 * are never consulted for caller identity.
 */
public final class MtlsPeerIdentityInterceptor implements ServerInterceptor {

    /** Context key holding the verified 32-byte SHA-256 DER fingerprint of the peer leaf certificate. */
    public static final Context.Key<byte[]> PEER_CERT_SHA256 =
            Context.key("protomolt.nlp.mtls.peer_cert_sha256");

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
            ServerCall<ReqT, RespT> call,
            Metadata headers,
            ServerCallHandler<ReqT, RespT> next) {
        SSLSession sslSession = call.getAttributes().get(Grpc.TRANSPORT_ATTR_SSL_SESSION);
        if (sslSession == null) {
            call.close(Status.UNAUTHENTICATED.withDescription(
                    "mTLS client certificate is required"), new Metadata());
            return new ServerCall.Listener<>() {
            };
        }
        Certificate[] peerCerts;
        try {
            peerCerts = sslSession.getPeerCertificates();
        } catch (SSLPeerUnverifiedException e) {
            call.close(Status.UNAUTHENTICATED.withDescription(
                    "mTLS peer certificate could not be verified"), new Metadata());
            return new ServerCall.Listener<>() {
            };
        }
        if (peerCerts == null || peerCerts.length == 0 || !(peerCerts[0] instanceof X509Certificate leaf)) {
            call.close(Status.UNAUTHENTICATED.withDescription(
                    "mTLS peer X.509 leaf certificate is required"), new Metadata());
            return new ServerCall.Listener<>() {
            };
        }
        byte[] fingerprint = HexAndDigestSupport.certificateFingerprint(leaf);
        Context authenticated = Context.current().withValue(PEER_CERT_SHA256, fingerprint);
        return Contexts.interceptCall(authenticated, call, headers, next);
    }
}
