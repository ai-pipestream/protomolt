package ai.protomolt.proto.grpc.policy;

import io.grpc.ManagedChannel;
import io.grpc.inprocess.InProcessChannelBuilder;
import org.junit.jupiter.api.Test;

import java.net.Inet6Address;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The address rule of {@link OutboundChannelPolicy}: each refused address class, operator CIDR
 * allowances, IPv4-mapped IPv6, and IP literal targets refused before any channel opens.
 */
class OutboundAddressPolicyTest {

    private static final OutboundAddressRule NO_ALLOWANCE = new OutboundAddressRule(Set.of());

    @Test
    void refusesEachSpecialUseClassByDefault() {
        Map<String, String> refused = Map.ofEntries(
                Map.entry("127.0.0.1", "loopback"),
                Map.entry("127.255.255.254", "loopback"),
                Map.entry("::1", "loopback"),
                Map.entry("169.254.169.254", "link-local"),
                Map.entry("169.254.0.1", "link-local"),
                Map.entry("fe80::1", "link-local"),
                Map.entry("febf::1", "link-local"),
                Map.entry("10.0.0.1", "private"),
                Map.entry("172.16.0.1", "private"),
                Map.entry("172.31.255.255", "private"),
                Map.entry("192.168.1.1", "private"),
                Map.entry("fec0::1", "private"),
                Map.entry("100.64.0.1", "shared (carrier-grade NAT)"),
                Map.entry("100.100.100.200", "shared (carrier-grade NAT)"),
                Map.entry("100.127.255.255", "shared (carrier-grade NAT)"),
                Map.entry("240.0.0.1", "reserved"),
                Map.entry("255.255.255.255", "reserved"),
                Map.entry("fc00::1", "unique-local"),
                Map.entry("fd12:3456::1", "unique-local"),
                Map.entry("224.0.0.1", "multicast"),
                Map.entry("239.255.255.250", "multicast"),
                Map.entry("ff02::1", "multicast"),
                Map.entry("0.0.0.0", "unspecified"),
                Map.entry("0.1.2.3", "unspecified"),
                Map.entry("::", "unspecified"));
        refused.forEach((literal, label) -> assertThat(classOf(NO_ALLOWANCE, literal))
                .as("class of %s", literal).isEqualTo(label));
    }

    @Test
    void admitsPublicAddressesNextToEachRefusedRange() {
        for (String literal : new String[] {
                "8.8.8.8", "126.255.255.255", "128.0.0.1", "169.253.255.255", "169.255.0.1",
                "9.255.255.255", "11.0.0.1", "172.15.255.255", "172.32.0.1", "192.167.255.255",
                "192.169.0.1", "1.0.0.0", "223.255.255.255", "2001:4860:4860::8888",
                "100.63.255.255", "100.128.0.1", "64:ff9a::7f00:1", "2001::7f00:1",
                "fe7f::1", "fbff::1", "fe00::1"}) {
            assertThat(classOf(NO_ALLOWANCE, literal)).as("class of %s", literal).isNull();
        }
    }

    @Test
    void judgesIpv4MappedAndCompatibleIpv6AsTheIpv4AddressTheyCarry() throws UnknownHostException {
        // InetAddress.ofLiteral unwraps a mapped literal itself; a resolver may still hand
        // gRPC an Inet6Address with the mapped bytes, so both forms are checked.
        assertThat(classOf(NO_ALLOWANCE, "::ffff:127.0.0.1")).isEqualTo("loopback");
        assertThat(NO_ALLOWANCE.refusedClass(mapped(127, 0, 0, 1)))
                .isEqualTo(OutboundAddressRule.AddressClass.LOOPBACK);
        assertThat(NO_ALLOWANCE.refusedClass(mapped(169, 254, 169, 254)))
                .isEqualTo(OutboundAddressRule.AddressClass.LINK_LOCAL);
        assertThat(NO_ALLOWANCE.refusedClass(mapped(10, 1, 2, 3)))
                .isEqualTo(OutboundAddressRule.AddressClass.PRIVATE);
        assertThat(NO_ALLOWANCE.refusedClass(mapped(8, 8, 8, 8))).isNull();
        assertThat(classOf(NO_ALLOWANCE, "::127.0.0.1")).isEqualTo("loopback");
        assertThat(classOf(NO_ALLOWANCE, "::ffff:7f00:1")).isEqualTo("loopback");
        // ::2 is IPv4-compatible 0.0.0.2, which is in 0.0.0.0/8.
        assertThat(classOf(NO_ALLOWANCE, "::2")).isEqualTo("unspecified");
    }

    @Test
    void judgesNat64And6to4AddressesByTheIpv4AddressTheyTranslateTo() {
        // NAT64 well-known prefix: the last 32 bits are the IPv4 destination.
        assertThat(classOf(NO_ALLOWANCE, "64:ff9b::7f00:1")).isEqualTo("loopback");
        assertThat(classOf(NO_ALLOWANCE, "64:ff9b::a9fe:a9fe")).isEqualTo("link-local");
        assertThat(classOf(NO_ALLOWANCE, "64:ff9b::a00:1")).isEqualTo("private");
        assertThat(classOf(NO_ALLOWANCE, "64:ff9b::6440:1"))
                .isEqualTo("shared (carrier-grade NAT)");
        // DNS64 answers for public IPv4 hosts keep working on IPv6-only networks.
        assertThat(classOf(NO_ALLOWANCE, "64:ff9b::808:808")).isNull();
        // Outside the /96 the prefix does not embed an address in the last 32 bits.
        assertThat(classOf(NO_ALLOWANCE, "64:ff9b:0:1::7f00:1")).isNull();
        // The local-use NAT64 prefix is refused whatever it embeds.
        assertThat(classOf(NO_ALLOWANCE, "64:ff9b:1::808:808")).isEqualTo("private");
        assertThat(classOf(NO_ALLOWANCE, "64:ff9b:2::7f00:1")).isNull();
        // 6to4: bits 16 to 47 are the IPv4 address of the relay destination.
        assertThat(classOf(NO_ALLOWANCE, "2002:7f00:1::1")).isEqualTo("loopback");
        assertThat(classOf(NO_ALLOWANCE, "2002:c0a8:101::1")).isEqualTo("private");
        assertThat(classOf(NO_ALLOWANCE, "2002:808:808::1")).isNull();

        // An IPv4 allowance does not open the translated path; an IPv6 one that covers the
        // address as written does.
        OutboundAddressRule loopbackV4 = new OutboundAddressRule(Set.of(
                OutboundCidr.parse("127.0.0.0/8")));
        assertThat(classOf(loopbackV4, "64:ff9b::7f00:1")).isEqualTo("loopback");
        assertThat(classOf(loopbackV4, "2002:7f00:1::1")).isEqualTo("loopback");
        OutboundAddressRule nat64 = new OutboundAddressRule(Set.of(
                OutboundCidr.parse("64:ff9b::/96")));
        assertThat(classOf(nat64, "64:ff9b::7f00:1")).isNull();
        assertThat(classOf(nat64, "2002:7f00:1::1")).isEqualTo("loopback");
    }

    @Test
    void anOperatorCidrAdmitsOnlyTheRangeItNames() throws UnknownHostException {
        OutboundAddressRule rule = new OutboundAddressRule(Set.of(
                OutboundCidr.parse("127.0.0.0/8"), OutboundCidr.parse("10.1.0.0/16"),
                OutboundCidr.parse("fd00::/8"), OutboundCidr.parse("172.16.0.0/13")));
        assertThat(classOf(rule, "127.0.0.1")).isNull();
        assertThat(classOf(rule, "127.9.9.9")).isNull();
        assertThat(rule.refusedClass(mapped(127, 0, 0, 1))).isNull();
        assertThat(classOf(rule, "::1")).isEqualTo("loopback");
        assertThat(classOf(rule, "10.1.255.255")).isNull();
        assertThat(classOf(rule, "10.2.0.1")).isEqualTo("private");
        assertThat(classOf(rule, "fd00::1")).isNull();
        assertThat(classOf(rule, "fc00::1")).isEqualTo("unique-local");
        // A prefix that ends inside an octet: 172.16.0.0/13 covers 172.16 through 172.23.
        assertThat(classOf(rule, "172.23.255.255")).isNull();
        assertThat(classOf(rule, "172.24.0.1")).isEqualTo("private");
        assertThat(classOf(rule, "169.254.169.254")).isEqualTo("link-local");

        // An IPv6 range never admits an IPv4-mapped address: it is judged as IPv4.
        OutboundAddressRule everyIpv6 = new OutboundAddressRule(Set.of(OutboundCidr.parse("::/0")));
        assertThat(everyIpv6.refusedClass(mapped(127, 0, 0, 1)))
                .isEqualTo(OutboundAddressRule.AddressClass.LOOPBACK);
        assertThat(classOf(everyIpv6, "fe80::1")).isNull();
    }

    @Test
    void refusesMalformedOrAmbiguousCidrs() {
        for (String invalid : new String[] {
                "127.0.0.1", "127.0.0.0/33", "::/129", "10.0.0.1/8", "10.0.0.0/08", "10.0.0.0/",
                "10.0.0.0//8", "/8", "127.1/32", "010.0.0.0/8", "localhost/32",
                "fe80::1%eth0/128", "::ffff:127.0.0.0/104", "::ffff:0:0/96", " 10.0.0.0/8",
                "10.0.0.0/8 ", "", "10.0.0.0/-1", "10.0.0.0/+8"}) {
            assertThatThrownBy(() -> OutboundCidr.parse(invalid))
                    .as("CIDR %s", invalid)
                    .isInstanceOf(IllegalArgumentException.class);
        }
        assertThatThrownBy(() -> OutboundCidr.parse(null))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> OutboundChannelPolicy.builder().allowCidr("10.0.0.1/8"))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("10.0.0.1/8");
        assertThat(OutboundCidr.parse("0.0.0.0/0").contains(bytes("8.8.8.8"))).isTrue();
        assertThat(OutboundCidr.parse("::/0").contains(bytes("8.8.8.8"))).isFalse();
    }

    @Test
    void refusesLiteralTargetsInARefusedClassAtValidation() {
        OutboundChannelPolicy policy = OutboundChannelPolicy.defaults();
        Map<String, String> refused = Map.of(
                "ipv4:127.0.0.1:50051", "loopback",
                "127.0.0.1:50051", "loopback",
                "dns:///127.0.0.1:50051", "loopback",
                "[::1]:50051", "loopback",
                "ipv6:[::ffff:7f00:1]:443", "loopback",
                "ipv4:169.254.169.254:80", "link-local",
                "10.0.0.8:443", "private",
                "[fd00::8]:443", "unique-local",
                "0.0.0.0:443", "unspecified",
                "224.0.0.1:443", "multicast");
        assertThatThrownBy(() -> policy.validateTarget("100.100.100.200:80", false))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("shared (carrier-grade NAT)");
        assertThatThrownBy(() -> policy.validateTarget("[64:ff9b::a9fe:a9fe]:80", false))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("link-local");
        refused.forEach((target, label) -> assertThatThrownBy(
                () -> policy.validateTarget(target, false))
                .as("target %s", target)
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining(target)
                .hasMessageContaining(label));

        assertThat(policy.validateTarget("8.8.8.8:443", true).scheme()).isEqualTo("ipv4");
        assertThat(policy.validateTarget("[2001:db8::1]:443", true).scheme()).isEqualTo("ipv6");
        // A DNS name is checked when it resolves, not here.
        assertThat(policy.validateTarget("localhost:443", true).scheme()).isEqualTo("dns");
    }

    @Test
    void anAllowedCidrAdmitsTheLiteralAndTheAllowanceIsReported() {
        OutboundChannelPolicy policy = OutboundChannelPolicy.builder()
                .allowedCidrs(Set.of("127.0.0.0/8", "::1/128"))
                .build();
        assertThat(policy.validateTarget("127.0.0.1:50051", false).host()).isEqualTo("127.0.0.1");
        assertThat(policy.validateTarget("[::1]:50051", false).host()).isEqualTo("::1");
        assertThat(policy.validateTarget("ipv6:[::ffff:7f00:1]:443", false).host())
                .isEqualTo("::ffff:7f00:1");
        assertThatThrownBy(() -> policy.validateTarget("10.0.0.1:443", false))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessageContaining("private");
        assertThat(policy.allowedCidrs()).containsExactly("127.0.0.0/8", "::1/128");
        assertThat(OutboundChannelPolicy.defaults().allowedCidrs()).isEmpty();
        assertThat(OutboundChannelPolicy.builder().allowCidr("10.0.0.0/8")
                .allowedCidrs(null).build().allowedCidrs()).isEmpty();
    }

    @Test
    void aRefusalNamesTheHostSettingThatAllowsARange() {
        OutboundChannelPolicy policy = OutboundChannelPolicy.builder()
                .allowanceSetting("--grpc-allowed-cidrs").build();
        assertThatThrownBy(() -> policy.validateTarget("127.0.0.1:50051", false))
                .isInstanceOf(OutboundChannelPolicyException.class)
                .hasMessage("gRPC target 127.0.0.1:50051 is in the refused loopback address"
                        + " class; no allowed outbound CIDR covers it; allow a range with"
                        + " --grpc-allowed-cidrs");
        assertThatThrownBy(() -> OutboundChannelPolicy.builder().allowanceSetting(" "))
                .isInstanceOf(IllegalArgumentException.class);
        // The setting is part of the rule, so two policies differing only in it do not share
        // a resolver route.
        assertThat(new OutboundAddressRule(Set.of(), "a"))
                .isNotEqualTo(new OutboundAddressRule(Set.of(), "b"))
                .isEqualTo(new OutboundAddressRule(Set.of(), "a"));
    }

    @Test
    void aRefusedLiteralNeverReachesTheOpenerOrHoldsASlot() {
        OutboundChannelPolicy policy = OutboundChannelPolicy.builder().maxActiveChannels(1).build();
        AtomicInteger opened = new AtomicInteger();
        assertThatThrownBy(() -> policy.open("169.254.169.254:80", false, target -> {
            opened.incrementAndGet();
            return InProcessChannelBuilder.forName("address-policy-refused").build();
        })).isInstanceOf(OutboundChannelPolicyException.class).hasMessageContaining("link-local");
        assertThat(opened).hasValue(0);
        ManagedChannel channel = policy.open("8.8.8.8:443", false,
                target -> InProcessChannelBuilder.forName("address-policy-public").build());
        channel.shutdownNow();
    }

    private static String classOf(OutboundAddressRule rule, String literal) {
        OutboundAddressRule.AddressClass refused = rule.refusedClass(InetAddress.ofLiteral(literal));
        return refused == null ? null : refused.label();
    }

    private static Inet6Address mapped(int a, int b, int c, int d) throws UnknownHostException {
        return Inet6Address.getByAddress(null, new byte[] {
                0, 0, 0, 0, 0, 0, 0, 0, 0, 0, (byte) 0xFF, (byte) 0xFF,
                (byte) a, (byte) b, (byte) c, (byte) d}, -1);
    }

    private static byte[] bytes(String literal) {
        return InetAddress.ofLiteral(literal).getAddress();
    }
}
