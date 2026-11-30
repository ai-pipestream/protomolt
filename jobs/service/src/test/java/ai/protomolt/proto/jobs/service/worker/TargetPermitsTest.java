package ai.protomolt.proto.jobs.service.worker;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import java.util.concurrent.Semaphore;
import org.junit.jupiter.api.Test;

/**
 * The per-target cap keys on the host a target names, not on how a service profile happens to
 * spell it: DNS names fold case (and a trailing root dot), and IP literals canonicalize, so
 * two spellings of one physical host share one permit pool. DNS aliases remain distinct —
 * unifying them would need resolution the worker deliberately does not do.
 */
class TargetPermitsTest {

    @Test
    void dnsNameCaseAndTrailingDotShareOnePermitPool() {
        TargetPermits permits = new TargetPermits(1);
        Semaphore held = permits.acquireWithin("LOCALHOST:443", 1_000);
        assertThatThrownBy(() -> permits.acquireWithin("localhost.:443", 10))
                .isInstanceOfSatisfying(StatusRuntimeException.class, failure ->
                        assertThat(failure.getStatus().getCode())
                                .isEqualTo(Status.Code.DEADLINE_EXCEEDED));
        held.release();
        permits.acquireWithin("localhost:443", 1_000).release();
    }

    @Test
    void ipv4SpellingsShareOnePermitPool() {
        TargetPermits permits = new TargetPermits(1);
        Semaphore held = permits.acquireWithin("127.000.0.1:8443", 1_000);
        assertThatThrownBy(() -> permits.acquireWithin("127.0.0.1:8443", 10))
                .isInstanceOf(StatusRuntimeException.class);
        held.release();
    }

    @Test
    void ipv6SpellingsShareOnePermitPool() {
        TargetPermits permits = new TargetPermits(1);
        Semaphore held = permits.acquireWithin("[0:0:0:0:0:0:0:1]:443", 1_000);
        assertThatThrownBy(() -> permits.acquireWithin("[::1]:443", 10))
                .isInstanceOf(StatusRuntimeException.class);
        held.release();
        // An unbracketed literal, as formatTarget would bracket it, is the same host too.
        Semaphore again = permits.acquireWithin("::1:443", 1_000);
        assertThatThrownBy(() -> permits.acquireWithin("[::1]:443", 10))
                .isInstanceOf(StatusRuntimeException.class);
        again.release();
    }

    @Test
    void resolverTargetsKeepTheirExactSpelling() {
        for (String target : new String[] {
                "ipv4:127.0.0.1:443", "ipv6:[::1]:443", "dns:///Example.COM:0443"}) {
            assertThat(TargetPermits.normalizeTargetKey(target)).isEqualTo(target);
        }
    }

    @Test
    void unparseableTargetsKeepTheirExactSpelling() {
        assertThat(TargetPermits.normalizeTargetKey("no-port")).isEqualTo("no-port");
        assertThat(TargetPermits.normalizeTargetKey("host:notaport")).isEqualTo("host:notaport");
        assertThat(TargetPermits.normalizeTargetKey("host:")).isEqualTo("host:");
        assertThat(TargetPermits.normalizeTargetKey("999.1.1.1:443")).isEqualTo("999.1.1.1:443");
        assertThat(TargetPermits.normalizeTargetKey("Example.COM:0443")).isEqualTo("example.com:443");
    }

    @Test
    void distinctHostsAndPortsKeepSeparatePools() {
        TargetPermits permits = new TargetPermits(1);
        Semaphore held = permits.acquireWithin("example.com:443", 1_000);
        permits.acquireWithin("example.com:8443", 10).release();
        permits.acquireWithin("other.example.com:443", 10).release();
        permits.acquireWithin("127.0.0.2:443", 10).release();
        held.release();
    }
}
