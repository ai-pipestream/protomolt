package ai.protomolt.proto.descriptors;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.ServiceDescriptor;
import java.io.IOException;
import java.io.OutputStream;
import java.security.DigestOutputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Existing platform descriptor identity, independent of mesh or registry clients.
 * Files are sorted by name; file contents, source information, options and unknown
 * fields inside each file remain unchanged for {@link #fingerprint(FileDescriptorSet)}.
 * Set-envelope unknown fields are not included, matching the original mesh algorithm.
 * Canonical service-closure methods strip {@code source_code_info} and sort the minimal
 * transitive import closure of a service deterministically by UTF-8 file name so profile
 * registration and pipeline compilation derive identical per-service schema identities.
 */
public final class DescriptorFingerprints {
    private static final Comparator<FileDescriptorProto> UTF8_FILE_NAME_ORDER =
            Comparator.comparing(
                    FileDescriptorProto::getNameBytes,
                    ByteString.unsignedLexicographicalComparator());

    private DescriptorFingerprints() {}

    /** Upper bound on the serialized output buffer used to fingerprint a descriptor closure. */
    public static int bufferBytes(FileDescriptorSet set) {
        return Math.min(set.getSerializedSize(), CodedOutputStream.DEFAULT_BUFFER_SIZE);
    }

    public static String fingerprint(FileDescriptorSet set) {
        var canonical = FileDescriptorSet.newBuilder().addAllFile(set.getFileList().stream()
                .sorted(Comparator.comparing(FileDescriptorProto::getName)).toList()).build();
        if (canonical.getSerializedSize() <= CodedOutputStream.DEFAULT_BUFFER_SIZE)
            return MessageFingerprints.sha256Hex(canonical.toByteArray());
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            var sink = new DigestOutputStream(OutputStream.nullOutputStream(), digest);
            var output = CodedOutputStream.newInstance(sink, bufferBytes(canonical));
            canonical.writeTo(output);
            output.flush();
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException | IOException failure) {
            throw new IllegalStateException("Cannot fingerprint descriptor closure", failure);
        }
    }

    public static String fingerprint(List<FileDescriptor> files) {
        return fingerprint(FileDescriptorSet.newBuilder()
                .addAllFile(files.stream().map(FileDescriptor::toProto).toList()).build());
    }

    /** Dependency-first closure of an already linked message descriptor. */
    public static FileDescriptorSet closure(Descriptor type) {
        Map<String, FileDescriptorProto> byName = new LinkedHashMap<>();
        collect(type.getFile(), byName);
        return FileDescriptorSet.newBuilder().addAllFile(byName.values()).build();
    }

    public static String fingerprintOf(Descriptor type) { return fingerprint(closure(type)); }

    /**
     * Canonicalizes a {@link FileDescriptorSet} by stripping {@code source_code_info},
     * deduplicating identical files by name, rejecting blank or conflicting file entries,
     * and sorting files in UTF-8 lexicographical order by {@code name}.
     */
    public static FileDescriptorSet canonicalizeWithoutSourceInfo(FileDescriptorSet set) {
        Objects.requireNonNull(set, "set");
        Map<String, FileDescriptorProto> byName = indexStrippedFiles(set);
        return sortedDescriptorSet(byName.values());
    }

    /**
     * Computes the lowercase SHA-256 hex digest of the canonicalized, {@code source_code_info}-free
     * deterministic serialization of {@code set}.
     */
    public static String canonicalFingerprint(FileDescriptorSet set) {
        return deterministicSha256(canonicalizeWithoutSourceInfo(set));
    }

    /**
     * Computes the lowercase SHA-256 hex digest of the canonicalized, {@code source_code_info}-free
     * deterministic serialization of {@code files}.
     */
    public static String canonicalFingerprint(List<FileDescriptor> files) {
        Objects.requireNonNull(files, "files");
        Map<String, FileDescriptorProto> byName = new LinkedHashMap<>();
        for (FileDescriptor file : files) {
            Objects.requireNonNull(file, "file");
            putConsistentFile(byName, stripSourceCodeInfo(file.toProto()));
        }
        return deterministicSha256(sortedDescriptorSet(byName.values()));
    }

    /**
     * Builds the canonical minimal transitive {@link FileDescriptorSet} closure required by
     * {@code service}: starting at {@code service.getFile()} and traversing all transitive
     * dependencies, stripping {@code source_code_info}, and sorting files by UTF-8 name.
     */
    public static FileDescriptorSet serviceClosure(ServiceDescriptor service) {
        Objects.requireNonNull(service, "service");
        Map<String, FileDescriptorProto> byName = new LinkedHashMap<>();
        ArrayDeque<FileDescriptor> queue = new ArrayDeque<>();
        queue.add(service.getFile());
        while (!queue.isEmpty()) {
            FileDescriptor current = queue.removeFirst();
            FileDescriptorProto stripped = stripSourceCodeInfo(current.toProto());
            FileDescriptorProto existing = byName.get(stripped.getName());
            if (existing != null) {
                if (!existing.equals(stripped)) {
                    throw new IllegalArgumentException(
                            "conflicting descriptor file in service closure: " + stripped.getName());
                }
                continue;
            }
            if (stripped.getName().isBlank()) {
                throw new IllegalArgumentException("descriptor file name must not be blank");
            }
            byName.put(stripped.getName(), stripped);
            // getDependencies() already includes public dependencies.
            queue.addAll(current.getDependencies());
        }
        return sortedDescriptorSet(byName.values());
    }

    /**
     * Builds the canonical minimal transitive {@link FileDescriptorSet} closure for
     * {@code serviceFullName} from an unlinked {@link FileDescriptorSet}, stripping
     * {@code source_code_info} and sorting files by UTF-8 name.
     * Absent {@code weak} imports are skipped, mirroring the linked
     * {@link #serviceClosure(ServiceDescriptor)} overload where absent weak imports
     * never appear in {@code getDependencies()}.
     */
    public static FileDescriptorSet serviceClosure(FileDescriptorSet set, String serviceFullName) {
        Objects.requireNonNull(set, "set");
        if (serviceFullName == null || serviceFullName.isBlank()) {
            throw new IllegalArgumentException("serviceFullName must not be blank");
        }
        Map<String, FileDescriptorProto> indexed = indexStrippedFiles(set);
        FileDescriptorProto defining = findServiceDefiningFile(indexed, serviceFullName);
        return buildTransitiveClosure(indexed, defining);
    }

    /**
     * Computes the canonical lowercase 64-character SHA-256 hex fingerprint of the minimal
     * transitive file closure of {@code service}.
     */
    public static String serviceClosureFingerprint(ServiceDescriptor service) {
        return deterministicSha256(serviceClosure(service));
    }

    /**
     * Computes the canonical lowercase 64-character SHA-256 hex fingerprint of the minimal
     * transitive file closure of {@code serviceFullName} within {@code set}.
     */
    public static String serviceClosureFingerprint(FileDescriptorSet set, String serviceFullName) {
        return deterministicSha256(serviceClosure(set, serviceFullName));
    }

    /**
     * Computes canonical transitive service-closure fingerprints for every service declared in
     * {@code files}, keyed by fully-qualified service name in deterministic sorted order.
     */
    public static Map<String, String> serviceClosureFingerprints(Iterable<FileDescriptor> files) {
        Objects.requireNonNull(files, "files");
        Map<String, String> fingerprints = new TreeMap<>();
        for (FileDescriptor file : files) {
            Objects.requireNonNull(file, "file");
            for (ServiceDescriptor service : file.getServices()) {
                String fingerprint = serviceClosureFingerprint(service);
                String previous = fingerprints.putIfAbsent(service.getFullName(), fingerprint);
                if (previous != null && !previous.equals(fingerprint)) {
                    throw new IllegalArgumentException(
                            "conflicting service definitions for " + service.getFullName());
                }
            }
        }
        return Collections.unmodifiableMap(fingerprints);
    }

    /**
     * Computes canonical transitive service-closure fingerprints for every service declared in
     * {@code set}, keyed by fully-qualified service name in deterministic sorted order.
     */
    public static Map<String, String> serviceClosureFingerprints(FileDescriptorSet set) {
        Objects.requireNonNull(set, "set");
        Map<String, FileDescriptorProto> indexed = indexStrippedFiles(set);
        Map<String, String> fingerprints = new TreeMap<>();
        for (FileDescriptorProto file : indexed.values()) {
            for (ServiceDescriptorProto service : file.getServiceList()) {
                String fullName = qualifiedServiceName(file.getPackage(), service.getName());
                if (fingerprints.containsKey(fullName)) {
                    throw new IllegalArgumentException(
                            "duplicate service declaration in descriptor set: " + fullName);
                }
                fingerprints.put(fullName, deterministicSha256(buildTransitiveClosure(indexed, file)));
            }
        }
        return Collections.unmodifiableMap(fingerprints);
    }

    private static FileDescriptorProto stripSourceCodeInfo(FileDescriptorProto proto) {
        return proto.hasSourceCodeInfo()
                ? proto.toBuilder().clearSourceCodeInfo().build()
                : proto;
    }

    private static Map<String, FileDescriptorProto> indexStrippedFiles(FileDescriptorSet set) {
        Map<String, FileDescriptorProto> byName = new LinkedHashMap<>();
        for (FileDescriptorProto file : set.getFileList()) {
            putConsistentFile(byName, stripSourceCodeInfo(file));
        }
        return byName;
    }

    private static void putConsistentFile(
            Map<String, FileDescriptorProto> byName,
            FileDescriptorProto stripped) {
        if (stripped.getName().isBlank()) {
            throw new IllegalArgumentException("descriptor file name must not be blank");
        }
        FileDescriptorProto existing = byName.putIfAbsent(stripped.getName(), stripped);
        if (existing != null && !existing.equals(stripped)) {
            throw new IllegalArgumentException(
                    "conflicting descriptor file in descriptor set: " + stripped.getName());
        }
    }

    private static FileDescriptorProto findServiceDefiningFile(
            Map<String, FileDescriptorProto> indexed,
            String serviceFullName) {
        FileDescriptorProto defining = null;
        for (FileDescriptorProto file : indexed.values()) {
            for (ServiceDescriptorProto service : file.getServiceList()) {
                if (serviceFullName.equals(qualifiedServiceName(file.getPackage(), service.getName()))) {
                    if (defining != null) {
                        throw new IllegalArgumentException(
                                "duplicate service declaration in descriptor set: " + serviceFullName);
                    }
                    defining = file;
                }
            }
        }
        if (defining == null) {
            throw new IllegalArgumentException(
                    "service '" + serviceFullName + "' is absent from descriptor set");
        }
        return defining;
    }

    private static FileDescriptorSet buildTransitiveClosure(
            Map<String, FileDescriptorProto> indexed,
            FileDescriptorProto root) {
        Map<String, FileDescriptorProto> closure = new LinkedHashMap<>();
        ArrayDeque<FileDescriptorProto> queue = new ArrayDeque<>();
        closure.put(root.getName(), root);
        queue.add(root);
        while (!queue.isEmpty()) {
            FileDescriptorProto current = queue.removeFirst();
            List<String> dependencies = current.getDependencyList();
            List<Integer> weakIndexes = current.getWeakDependencyList();
            for (int i = 0; i < dependencies.size(); i++) {
                String depName = dependencies.get(i);
                if (closure.containsKey(depName)) {
                    continue;
                }
                FileDescriptorProto dep = indexed.get(depName);
                if (dep == null) {
                    if (weakIndexes.contains(i)) {
                        continue;
                    }
                    throw new IllegalArgumentException(
                            "missing descriptor import '" + depName + "' required by '"
                                    + current.getName() + "'");
                }
                closure.put(depName, dep);
                queue.add(dep);
            }
        }
        return sortedDescriptorSet(closure.values());
    }

    private static String qualifiedServiceName(String protoPackage, String serviceName) {
        return protoPackage == null || protoPackage.isEmpty()
                ? serviceName
                : protoPackage + "." + serviceName;
    }

    private static FileDescriptorSet sortedDescriptorSet(Iterable<FileDescriptorProto> files) {
        List<FileDescriptorProto> sorted = new ArrayList<>();
        for (FileDescriptorProto file : files) {
            sorted.add(file);
        }
        sorted.sort(UTF8_FILE_NAME_ORDER);
        return FileDescriptorSet.newBuilder().addAllFile(sorted).build();
    }

    private static String deterministicSha256(FileDescriptorSet canonical) {
        if (canonical.getSerializedSize() <= CodedOutputStream.DEFAULT_BUFFER_SIZE) {
            return MessageFingerprints.fingerprint(canonical);
        }
        try {
            var digest = MessageDigest.getInstance("SHA-256");
            var sink = new DigestOutputStream(OutputStream.nullOutputStream(), digest);
            var output = CodedOutputStream.newInstance(sink, bufferBytes(canonical));
            output.useDeterministicSerialization();
            canonical.writeTo(output);
            output.flush();
            return HexFormat.of().formatHex(digest.digest());
        } catch (NoSuchAlgorithmException | IOException failure) {
            throw new IllegalStateException("Cannot fingerprint descriptor closure", failure);
        }
    }

    private static void collect(FileDescriptor file, Map<String, FileDescriptorProto> byName) {
        if (byName.containsKey(file.getName())) return;
        for (FileDescriptor dependency : file.getDependencies()) collect(dependency, byName);
        for (FileDescriptor dependency : file.getPublicDependencies()) collect(dependency, byName);
        byName.put(file.getName(), file.toProto());
    }
}
