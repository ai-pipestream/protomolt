package ai.protomolt.proto.nlp.turboembed;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import turbo.audit.v1.PiiAccessEvent;
import turbo.audit.v1.PiiAccessKindGrant;
import turbo.audit.v1.PiiAccessMention;

/**
 * Canonical SHA-256 event-id derivation matching Turboembed's {@code turbo-pii-access-v1\0}
 * digest specification byte-for-byte.
 *
 * <p>The derived id binds the release recipient certificate fingerprint, operation key,
 * source input digest, canonically sorted mentions (including explicit redaction-policy
 * presence markers), canonically sorted effective kind grants, and policy digest.
 * Attempt id, timestamp, and document id are intentionally excluded so retries of the
 * same logical release share one deterministic 64-character lowercase hexadecimal id.
 */
public final class TurboAuditEventId {

    private static final byte[] EVENT_DOMAIN =
            "turbo-pii-access-v1\0".getBytes(StandardCharsets.US_ASCII);

    static final Comparator<PiiAccessMention> MENTION_ORDER = (a, b) -> {
        int layerCmp = compareUtf8Unsigned(a.getLayerInstance(), b.getLayerInstance());
        if (layerCmp != 0) {
            return layerCmp;
        }
        return Integer.compareUnsigned(a.getIndex(), b.getIndex());
    };

    private static final Comparator<PiiAccessKindGrant> EFFECTIVE_ORDER = (a, b) -> {
        int kindCmp = Integer.compareUnsigned(a.getBuiltinKind(), b.getBuiltinKind());
        if (kindCmp != 0) {
            return kindCmp;
        }
        return compareUtf8Unsigned(a.getCustomKind(), b.getCustomKind());
    };

    private TurboAuditEventId() {
    }

    /**
     * Computes the canonical 64-character lowercase hexadecimal SHA-256 {@code event_id}
     * for {@code event}.
     */
    public static String compute(PiiAccessEvent event) {
        Objects.requireNonNull(event, "event");
        List<PiiAccessMention> mentions = new ArrayList<>(event.getMentionsList());
        mentions.sort(MENTION_ORDER);
        List<PiiAccessKindGrant> effective = orderedGrants(event);

        MessageDigest md = sha256();
        md.update(EVENT_DOMAIN);
        updateLengthPrefixed(md, event.getServiceFingerprint().toByteArray());
        updateLengthPrefixedUtf8(md, event.getOperationKey());
        updateLengthPrefixed(md, event.getInputDigest().toByteArray());

        updateU64Be(md, mentions.size());
        for (PiiAccessMention mention : mentions) {
            updateLengthPrefixedUtf8(md, mention.getLayerInstance());
            updateU32Be(md, mention.getIndex());
            updateU32Be(md, mention.getBuiltinKind());
            updateLengthPrefixedUtf8(md, mention.getCustomKind());
            updateU32Be(md, mention.getFormValue());
            if (mention.getRedactionPolicyDigest().isEmpty()) {
                md.update((byte) 0);
            } else {
                md.update((byte) 1);
                updateLengthPrefixed(md, mention.getRedactionPolicyDigest().toByteArray());
                updateU64Be(md, mention.getPolicyRevision());
                updateLengthPrefixedUtf8(md, mention.getRuleId());
            }
        }

        updateU64Be(md, effective.size());
        for (PiiAccessKindGrant grant : effective) {
            updateU32Be(md, grant.getBuiltinKind());
            updateLengthPrefixedUtf8(md, grant.getCustomKind());
            updateU64Be(md, grant.getFormsCount());
            for (int i = 0; i < grant.getFormsCount(); i++) {
                updateU32Be(md, grant.getFormsValue(i));
            }
        }

        updateLengthPrefixed(md, event.getPolicyDigest().toByteArray());
        return HexAndDigestSupport.toLowerHex(md.digest());
    }

    static List<PiiAccessKindGrant> orderedGrants(PiiAccessEvent event) {
        return event.getEffectiveList().stream().sorted(EFFECTIVE_ORDER).toList();
    }

    private static int compareUtf8Unsigned(String a, String b) {
        return Arrays.compareUnsigned(
                a.getBytes(StandardCharsets.UTF_8),
                b.getBytes(StandardCharsets.UTF_8));
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 MessageDigest unavailable", e);
        }
    }

    private static void updateLengthPrefixedUtf8(MessageDigest md, String value) {
        updateLengthPrefixed(md, value.getBytes(StandardCharsets.UTF_8));
    }

    private static void updateLengthPrefixed(MessageDigest md, byte[] bytes) {
        updateU64Be(md, bytes.length);
        md.update(bytes);
    }

    private static void updateU64Be(MessageDigest md, long value) {
        byte[] buf = ByteBuffer.allocate(Long.BYTES).order(ByteOrder.BIG_ENDIAN).putLong(value).array();
        md.update(buf);
    }

    private static void updateU32Be(MessageDigest md, int value) {
        byte[] buf = ByteBuffer.allocate(Integer.BYTES).order(ByteOrder.BIG_ENDIAN).putInt(value).array();
        md.update(buf);
    }
}
