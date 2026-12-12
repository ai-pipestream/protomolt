package ai.protomolt.proto.grpc.policy;

import javax.net.ssl.HostnameVerifier;
import javax.net.ssl.SNIHostName;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.Proxy;
import java.net.Socket;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;

/**
 * Opens the socket for one hop of {@link OutboundHttpClient}: resolves the target once and
 * filters every address through the policy's {@link OutboundAddressRule}, connects a
 * {@code Socket(Proxy.NO_PROXY)} to an admitted address (or tunnels through a CIDR-covered
 * proxy), and upgrades to TLS with hostname verification.
 */
record OutboundHttpConnector(OutboundChannelPolicy policy,
                             OutboundHttpClient.AddressResolver addressResolver,
                             SSLSocketFactory sslSocketFactory,
                             HostnameVerifier hostnameVerifier) {

    private List<InetAddress> resolveAdmittedAddresses(OutboundChannelPolicy.ValidatedTarget target)
            throws IOException {
        if (!target.scheme().equals("dns")) {
            return List.of(InetAddress.ofLiteral(target.host()));
        }
        InetAddress[] resolved = addressResolver.resolve(target.host());
        if (resolved == null || resolved.length == 0) {
            throw new IOException("DNS returned no addresses for " + target.host());
        }
        List<InetAddress> admitted = new ArrayList<>(resolved.length);
        Set<String> refusedClasses = new TreeSet<>();
        for (InetAddress candidate : resolved) {
            if (candidate == null) {
                continue;
            }
            OutboundAddressRule.AddressClass refused = policy.addressRule().refusedClass(candidate);
            if (refused == null) {
                admitted.add(candidate);
            } else {
                refusedClasses.add(refused.label());
            }
        }
        if (admitted.isEmpty()) {
            String classes = refusedClasses.isEmpty()
                    ? "unresolved" : String.join(", ", refusedClasses);
            throw new OutboundChannelPolicyException("outbound policy refused every address"
                    + " resolved for " + OutboundHttpClient.formatHostPort(target.host(), target.port())
                    + " (" + classes + "); " + policy.addressRule().uncovered("them"));
        }
        return admitted;
    }

    /**
     * Connects to {@code target} directly (trying each admitted address, but only for connect
     * failures: once a request is sent the server may commit it even if its reply is lost) or
     * through the proxy tunnel, then upgrades to TLS when the target asks for it. The caller
     * owns the returned socket; on failure nothing is left open.
     */
    Socket open(OutboundChannelPolicy.ValidatedTarget target, OutboundHttpProxy.Route route,
                Duration connectTimeout, long setupDeadlineNanos) throws IOException {
        long timeoutMillis = OutboundHttpClient.toPositiveMillis(connectTimeout, "HTTP connect timeout");
        if (route.proxied()) {
            int connectMs = (int) Math.min(
                    timeoutMillis, OutboundHttpWire.remainingMillis(setupDeadlineNanos));
            Socket raw = OutboundHttpProxy.openTunnel(route,
                    OutboundHttpClient.formatHostPort(target.host(), target.port()),
                    connectMs, setupDeadlineNanos);
            return secure(raw, target, setupDeadlineNanos);
        }
        IOException lastConnectError = null;
        for (InetAddress address : resolveAdmittedAddresses(target)) {
            int connectMs = (int) Math.min(
                    timeoutMillis, OutboundHttpWire.remainingMillis(setupDeadlineNanos));
            Socket raw = new Socket(Proxy.NO_PROXY);
            try {
                raw.connect(new InetSocketAddress(address, target.port()), connectMs);
            } catch (IOException e) {
                OutboundHttpClient.closeQuietly(raw);
                if (lastConnectError != null) {
                    e.addSuppressed(lastConnectError);
                }
                lastConnectError = e;
                continue;
            }
            return secure(raw, target, setupDeadlineNanos);
        }
        throw Objects.requireNonNull(lastConnectError, "no admitted address attempted");
    }

    private Socket secure(Socket raw, OutboundChannelPolicy.ValidatedTarget target,
                          long setupDeadlineNanos) throws IOException {
        if (!target.tls()) {
            return raw;
        }
        try {
            return upgradeToTls(raw, target, setupDeadlineNanos);
        } catch (IOException | RuntimeException e) {
            OutboundHttpClient.closeQuietly(raw);
            throw e;
        }
    }

    private Socket upgradeToTls(Socket raw, OutboundChannelPolicy.ValidatedTarget target,
                                long deadlineNanos) throws IOException {
        SSLSocket ssl = (SSLSocket) sslSocketFactory.createSocket(
                raw, target.host(), target.port(), true);
        ssl.setSoTimeout(OutboundHttpWire.remainingMillis(deadlineNanos));
        SSLParameters params = ssl.getSSLParameters();
        if (hostnameVerifier == null) {
            params.setEndpointIdentificationAlgorithm("HTTPS");
        }
        if (target.scheme().equals("dns")) {
            params.setServerNames(List.of(new SNIHostName(target.host())));
        }
        ssl.setSSLParameters(params);
        ssl.startHandshake();
        if (hostnameVerifier != null && !hostnameVerifier.verify(target.host(), ssl.getSession())) {
            ssl.close();
            throw new SSLHandshakeException(
                    "TLS peer certificate did not match host " + target.host());
        }
        return ssl;
    }
}
