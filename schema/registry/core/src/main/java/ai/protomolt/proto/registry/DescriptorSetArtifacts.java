package ai.protomolt.proto.registry;

import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.InvalidProtocolBufferException;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.LinkOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;

/** Validation and content identity for registry-owned descriptor-set artifacts. */
public final class DescriptorSetArtifacts {

    /** Maximum accepted descriptor-set size, checked before reading stored bytes. */
    public static final int MAX_BYTES = 16 * 1024 * 1024;

    private DescriptorSetArtifacts() {
    }

    public static void requireFingerprint(String fingerprint) {
        if (fingerprint == null || !isLowercaseSha256Hex(fingerprint)) {
            throw new IllegalArgumentException(
                    "descriptor fingerprint must be a lowercase SHA-256 hex string");
        }
    }

    /** Exactly 64 chars, each in {@code 0-9} or {@code a-f}. */
    private static boolean isLowercaseSha256Hex(String fingerprint) {
        if (fingerprint.length() != 64) {
            return false;
        }
        for (int i = 0; i < fingerprint.length(); i++) {
            char c = fingerprint.charAt(i);
            if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) {
                return false;
            }
        }
        return true;
    }

    public static void validate(String fingerprint, ByteString descriptorSet) {
        requireFingerprint(fingerprint);
        Objects.requireNonNull(descriptorSet, "descriptorSet");
        if (descriptorSet.isEmpty()) {
            throw new IllegalArgumentException("descriptor set must not be empty");
        }
        if (descriptorSet.size() > MAX_BYTES) {
            throw new IllegalArgumentException("descriptor set exceeds the 16 MiB limit");
        }
        if (!fingerprint.equals(sha256(descriptorSet))) {
            throw new IllegalArgumentException(
                    "descriptor fingerprint does not match descriptor-set bytes");
        }
        try {
            FileDescriptorSet parsed = FileDescriptorSet.parseFrom(descriptorSet);
            if (parsed.getFileCount() == 0) {
                throw new IllegalArgumentException(
                        "descriptor set must contain at least one file");
            }
        } catch (InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("descriptor set is not a FileDescriptorSet", e);
        }
    }

    public static ByteString read(Path path, String fingerprint) throws IOException {
        byte[] bytes;
        try (InputStream input = Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS)) {
            bytes = input.readNBytes(MAX_BYTES + 1);
        }
        if (bytes.length > MAX_BYTES) {
            throw new IllegalArgumentException("descriptor set exceeds the 16 MiB limit");
        }
        ByteString descriptorSet = ByteString.copyFrom(bytes);
        validate(fingerprint, descriptorSet);
        return descriptorSet;
    }

    /** Computes the lowercase 64-character SHA-256 hex digest of {@code bytes}. */
    public static String sha256(ByteString bytes) {
        Objects.requireNonNull(bytes, "bytes");
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(bytes.toByteArray()));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable", e);
        }
    }
}
