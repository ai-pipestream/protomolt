package ai.protomolt.proto.grpc.policy;

import java.util.LinkedHashSet;
import java.util.Set;

/**
 * The CIDR allowance setting every ProtoMolt host reads the same way, so one variable admits
 * loopback or a private network for {@code protomolt-serve}, {@code protomolt-mcp}, the local
 * ACP agent and the CLI alike.
 *
 * <p>The value is a comma-separated list of CIDRs such as {@code 127.0.0.0/8,::1/128}. Unset
 * or blank allows no special-use range: there is no built-in allowance, and a host that needs
 * loopback says so in its launch configuration.</p>
 */
public final class OutboundAllowedCidrs {

    /** The environment variable hosts read the allowance from. */
    public static final String ENVIRONMENT_VARIABLE = "PROTOMOLT_GRPC_ALLOWED_CIDRS";

    private OutboundAllowedCidrs() {
    }

    /**
     * Splits a comma-separated CIDR list. Spaces around an item are ignored; an empty item,
     * as in {@code 10.0.0.0/8,,::1/128}, is refused rather than skipped.
     *
     * @param value the setting's value; null or blank means no allowance
     * @return the items in order, not yet checked as CIDRs
     */
    public static Set<String> parse(String value) {
        Set<String> items = new LinkedHashSet<>();
        if (value == null || value.isBlank()) {
            return items;
        }
        for (String item : OutboundChannelPolicy.splitKeepEmpty(value, ',')) {
            if (item.isBlank()) {
                throw new IllegalArgumentException("allowed CIDR list contains an empty value");
            }
            items.add(item.strip());
        }
        return items;
    }

    /**
     * Builds {@link OutboundChannelPolicy#defaults()} with the allowances in {@code value},
     * whose address refusals name {@code setting}.
     *
     * @param value the setting's value; null or blank allows no special-use range
     * @param setting how the host's operator sets the allowance, such as a flag or variable
     *        name; it leads the error for a malformed value and ends every address refusal
     * @throws IllegalArgumentException naming {@code setting} when the value is malformed
     */
    public static OutboundChannelPolicy policy(String value, String setting) {
        return policyBuilder(value, setting).build();
    }

    /** A builder with the same validated allowance, for hosts that further restrict the target. */
    public static OutboundChannelPolicy.Builder policyBuilder(String value, String setting) {
        OutboundChannelPolicy.Builder builder = OutboundChannelPolicy.builder()
                .allowanceSetting(setting);
        try {
            builder.allowedCidrs(parse(value));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException(setting + ": " + e.getMessage(), e);
        }
        return builder;
    }

    /** The policy for a host whose only allowance setting is {@link #ENVIRONMENT_VARIABLE}. */
    public static OutboundChannelPolicy policyFromEnvironment() {
        return policy(System.getenv(ENVIRONMENT_VARIABLE), ENVIRONMENT_VARIABLE);
    }
}
