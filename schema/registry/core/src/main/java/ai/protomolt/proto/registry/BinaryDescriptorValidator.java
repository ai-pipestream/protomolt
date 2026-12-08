package ai.protomolt.proto.registry;

import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.helpers.BinaryProtobufIdentifierValidator;
import ai.protomolt.proto.helpers.ProtoFqnConflictDetector;
import ai.protomolt.proto.helpers.ProtoSchemaValidationException;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.Any;
import com.google.protobuf.Api;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumDescriptorProto;
import com.google.protobuf.DescriptorProtos.EnumValueDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.DescriptorProtos.MethodDescriptorProto;
import com.google.protobuf.DescriptorProtos.OneofDescriptorProto;
import com.google.protobuf.DescriptorProtos.ServiceDescriptorProto;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Duration;
import com.google.protobuf.Empty;
import com.google.protobuf.FieldMask;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.SourceContext;
import com.google.protobuf.StringValue;
import com.google.protobuf.Struct;
import com.google.protobuf.Timestamp;
import com.google.protobuf.Type;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Strict validator and linker for binary {@link FileDescriptorSet} registrations.
 *
 * <p>Rejects empty or oversized payloads, malformed wire bytes, structural unknown fields outside
 * {@code *Options} extension containers, missing or unsafe file names, duplicate file names,
 * illegal protobuf identifiers, proto2 {@code group} fields, duplicate or cyclic imports,
 * missing transitive imports, linkage failures under {@code FileDescriptor.buildFrom(...,
 * false)}, cross-file FQN redefinition conflicts, and ambiguous multi-root entry files.</p>
 *
 * <p>Proto2 {@code group} fields are refused rather than rendered: the deterministic
 * {@code .proto} renderer cannot emit them without silent field loss (the text toolchain's
 * linker rejects {@code group} syntax), so accepting them would corrupt the binary-to-text
 * decomposition path used when federating to text-only peers.</p>
 */
public final class BinaryDescriptorValidator {

    private static final String WELL_KNOWN_PREFIX = "google/protobuf/";

    /**
     * Validated binary descriptor-set payload with linked descriptors and resolved entry metadata.
     *
     * @param parsedSet        parsed {@link FileDescriptorSet}
     * @param linkedFiles      linked {@link FileDescriptor}s in dependency-first order
     * @param artifact         resolved entry file, fingerprints, and exact raw bytes
     * @param entrySchemaText  deterministic {@code .proto} source text of {@code entryFile}
     */
    public record ValidatedDescriptorSet(
            FileDescriptorSet parsedSet,
            Map<String, FileDescriptor> linkedFiles,
            DescriptorRegistrationResult.Artifact artifact,
            String entrySchemaText) {

        public ValidatedDescriptorSet {
            Objects.requireNonNull(parsedSet, "parsedSet");
            linkedFiles = Map.copyOf(Objects.requireNonNull(linkedFiles, "linkedFiles"));
            Objects.requireNonNull(artifact, "artifact");
            Objects.requireNonNull(entrySchemaText, "entrySchemaText");
        }

        /** Builds a self-contained {@link ProtoSourceSet} for all non-WKT files in topological order. */
        public ProtoSourceSet toProtoSourceSet(String origin) {
            ProtoSourceSet.Builder builder = ProtoSourceSet.builder();
            for (Map.Entry<String, FileDescriptor> entry : linkedFiles.entrySet()) {
                String name = entry.getKey();
                if (name.startsWith(WELL_KNOWN_PREFIX) && wellKnownDescriptor(name) != null) {
                    continue;
                }
                builder.add(
                        name,
                        DescriptorProtoPrinter.print(entry.getValue(), linkedFiles.values()),
                        origin);
            }
            if (!linkedFiles.isEmpty() && builder.build().isEmpty()) {
                FileDescriptor root = linkedFiles.get(artifact.entryFile());
                builder.add(
                        artifact.entryFile(),
                        DescriptorProtoPrinter.print(root, linkedFiles.values()),
                        origin);
            }
            return builder.build();
        }
    }

    private BinaryDescriptorValidator() {
    }

    /**
     * Parses, validates, and links {@code rawBytes} for registration under {@code subject}.
     *
     * @param subject            target subject name
     * @param rawBytes           raw serialized {@link FileDescriptorSet} bytes
     * @param requestedEntryFile explicit entry file name, or empty for automatic root selection
     * @return validated descriptor set and exact artifact metadata
     * @throws InvalidSchemaException if any structural, linkage, or entry-selection rule fails
     */
    public static ValidatedDescriptorSet validate(
            String subject,
            ByteString rawBytes,
            String requestedEntryFile) throws InvalidSchemaException {
        RegistrationSupport.requireSubject(subject);
        Objects.requireNonNull(rawBytes, "rawBytes");
        String entryHint = requestedEntryFile == null ? "" : requestedEntryFile.trim();

        if (rawBytes.isEmpty()) {
            throw new InvalidSchemaException(subject, "descriptor set must not be empty");
        }
        if (rawBytes.size() > DescriptorSetArtifacts.MAX_BYTES) {
            throw new InvalidSchemaException(subject, "descriptor set exceeds the 16 MiB limit");
        }

        FileDescriptorSet parsed = parseStrictEnvelope(subject, rawBytes);
        if (parsed.getFileCount() == 0) {
            throw new InvalidSchemaException(
                    subject, "descriptor set must contain at least one file");
        }

        Map<String, FileDescriptorProto> filesByName = indexAndValidateFiles(subject, parsed);
        Map<String, FileDescriptor> linked = linkAllFiles(subject, filesByName);
        verifyNoFqnConflicts(subject, filesByName);

        String entryFile = resolveEntryFile(subject, entryHint, filesByName);
        FileDescriptor entryDescriptor = linked.get(entryFile);
        String entrySchemaText = DescriptorProtoPrinter.print(entryDescriptor, linked.values());
        String sha256 = DescriptorSetArtifacts.sha256(rawBytes);
        String canonicalFingerprint = DescriptorFingerprints.fingerprint(parsed);
        DescriptorRegistrationResult.Artifact artifact = new DescriptorRegistrationResult.Artifact(
                entryFile, sha256, canonicalFingerprint, rawBytes);
        return new ValidatedDescriptorSet(parsed, linked, artifact, entrySchemaText);
    }

    private static FileDescriptorSet parseStrictEnvelope(String subject, ByteString rawBytes)
            throws InvalidSchemaException {
        FileDescriptorSet parsed;
        try {
            parsed = FileDescriptorSet.parseFrom(rawBytes);
        } catch (InvalidProtocolBufferException e) {
            throw new InvalidSchemaException(
                    subject, "malformed FileDescriptorSet bytes: " + e.getMessage(), e);
        }
        if (!parsed.getUnknownFields().isEmpty()) {
            throw new InvalidSchemaException(
                    subject, "FileDescriptorSet carries disallowed unknown envelope fields");
        }
        return parsed;
    }

    private static Map<String, FileDescriptorProto> indexAndValidateFiles(
            String subject,
            FileDescriptorSet parsed) throws InvalidSchemaException {
        Map<String, FileDescriptorProto> files = new LinkedHashMap<>();
        for (FileDescriptorProto file : parsed.getFileList()) {
            if (!file.hasName() || file.getName().isBlank()) {
                throw new InvalidSchemaException(
                        subject, "FileDescriptorProto is missing a file name");
            }
            String name = file.getName();
            validateSafeProtoPath(subject, name);
            if (files.putIfAbsent(name, file) != null) {
                throw new InvalidSchemaException(
                        subject, "duplicate file name in FileDescriptorSet: " + name);
            }
            rejectStructuralUnknownFields(subject, name, file);
            validateIdentifiers(subject, name, file);
            rejectGroups(subject, name, file);
            validateDependencyDeclarations(subject, file);
        }
        return files;
    }

    private static void validateSafeProtoPath(String subject, String path)
            throws InvalidSchemaException {
        if (path.startsWith("/") || path.endsWith("/") || path.indexOf('\\') >= 0
                || path.indexOf('\0') >= 0) {
            throw new InvalidSchemaException(
                    subject, "unsafe descriptor file path: '" + path + "'");
        }
        int start = 0;
        while (start <= path.length()) {
            int slash = path.indexOf('/', start);
            String segment = slash < 0 ? path.substring(start) : path.substring(start, slash);
            if (segment.isEmpty() || ".".equals(segment) || "..".equals(segment)) {
                throw new InvalidSchemaException(
                        subject, "unsafe descriptor file path: '" + path + "'");
            }
            if (slash < 0) {
                break;
            }
            start = slash + 1;
        }
    }

    private static void rejectStructuralUnknownFields(
            String subject,
            String fileName,
            FileDescriptorProto file) throws InvalidSchemaException {
        if (!file.getUnknownFields().isEmpty()) {
            throw new InvalidSchemaException(
                    subject, "disallowed unknown fields on FileDescriptorProto '" + fileName + "'");
        }
        for (DescriptorProto message : file.getMessageTypeList()) {
            rejectMessageUnknownFields(subject, fileName, message);
        }
        for (EnumDescriptorProto enumProto : file.getEnumTypeList()) {
            rejectEnumUnknownFields(subject, fileName, enumProto);
        }
        for (FieldDescriptorProto ext : file.getExtensionList()) {
            if (!ext.getUnknownFields().isEmpty()) {
                throw new InvalidSchemaException(
                        subject, "disallowed unknown fields on extension in '" + fileName + "'");
            }
        }
        for (ServiceDescriptorProto service : file.getServiceList()) {
            if (!service.getUnknownFields().isEmpty()) {
                throw new InvalidSchemaException(
                        subject, "disallowed unknown fields on service in '" + fileName + "'");
            }
            for (MethodDescriptorProto method : service.getMethodList()) {
                if (!method.getUnknownFields().isEmpty()) {
                    throw new InvalidSchemaException(
                            subject, "disallowed unknown fields on method in '" + fileName + "'");
                }
            }
        }
    }

    private static void rejectMessageUnknownFields(
            String subject,
            String fileName,
            DescriptorProto message) throws InvalidSchemaException {
        if (!message.getUnknownFields().isEmpty()) {
            throw new InvalidSchemaException(
                    subject,
                    "disallowed unknown fields on DescriptorProto '"
                            + message.getName() + "' in '" + fileName + "'");
        }
        for (FieldDescriptorProto field : message.getFieldList()) {
            if (!field.getUnknownFields().isEmpty()) {
                throw new InvalidSchemaException(
                        subject, "disallowed unknown fields on field in '" + fileName + "'");
            }
        }
        for (OneofDescriptorProto oneof : message.getOneofDeclList()) {
            if (!oneof.getUnknownFields().isEmpty()) {
                throw new InvalidSchemaException(
                        subject, "disallowed unknown fields on oneof in '" + fileName + "'");
            }
        }
        for (FieldDescriptorProto ext : message.getExtensionList()) {
            if (!ext.getUnknownFields().isEmpty()) {
                throw new InvalidSchemaException(
                        subject, "disallowed unknown fields on extension in '" + fileName + "'");
            }
        }
        for (EnumDescriptorProto nestedEnum : message.getEnumTypeList()) {
            rejectEnumUnknownFields(subject, fileName, nestedEnum);
        }
        for (DescriptorProto nested : message.getNestedTypeList()) {
            rejectMessageUnknownFields(subject, fileName, nested);
        }
    }

    private static void rejectEnumUnknownFields(
            String subject,
            String fileName,
            EnumDescriptorProto enumProto) throws InvalidSchemaException {
        if (!enumProto.getUnknownFields().isEmpty()) {
            throw new InvalidSchemaException(
                    subject, "disallowed unknown fields on enum in '" + fileName + "'");
        }
        for (EnumValueDescriptorProto val : enumProto.getValueList()) {
            if (!val.getUnknownFields().isEmpty()) {
                throw new InvalidSchemaException(
                        subject, "disallowed unknown fields on enum value in '" + fileName + "'");
            }
        }
    }

    private static void validateIdentifiers(
            String subject,
            String fileName,
            FileDescriptorProto file) throws InvalidSchemaException {
        try {
            BinaryProtobufIdentifierValidator.validate(fileName, file);
        } catch (ProtoSchemaValidationException e) {
            throw new InvalidSchemaException(subject, e.getMessage(), e);
        }
    }

    private static void rejectGroups(
            String subject,
            String fileName,
            FileDescriptorProto file) throws InvalidSchemaException {
        for (DescriptorProto message : file.getMessageTypeList()) {
            rejectMessageGroups(subject, fileName, message);
        }
        for (FieldDescriptorProto ext : file.getExtensionList()) {
            rejectGroupField(subject, fileName, ext);
        }
    }

    private static void rejectMessageGroups(
            String subject,
            String fileName,
            DescriptorProto message) throws InvalidSchemaException {
        for (FieldDescriptorProto field : message.getFieldList()) {
            rejectGroupField(subject, fileName, field);
        }
        for (FieldDescriptorProto ext : message.getExtensionList()) {
            rejectGroupField(subject, fileName, ext);
        }
        for (DescriptorProto nested : message.getNestedTypeList()) {
            rejectMessageGroups(subject, fileName, nested);
        }
    }

    private static void rejectGroupField(
            String subject,
            String fileName,
            FieldDescriptorProto field) throws InvalidSchemaException {
        if (field.getType() == FieldDescriptorProto.Type.TYPE_GROUP) {
            throw new InvalidSchemaException(
                    subject,
                    "proto2 'group' fields are not supported (field '" + field.getName()
                            + "' in '" + fileName
                            + "'); remove the group or register a group-free equivalent");
        }
    }

    private static void validateDependencyDeclarations(String subject, FileDescriptorProto file)
            throws InvalidSchemaException {
        Set<String> seenDeps = new HashSet<>();
        for (String dep : file.getDependencyList()) {
            if (dep == null || dep.isBlank()) {
                throw new InvalidSchemaException(
                        subject, "blank import in '" + file.getName() + "'");
            }
            if (!seenDeps.add(dep)) {
                throw new InvalidSchemaException(
                        subject, "duplicate import '" + dep + "' in '" + file.getName() + "'");
            }
        }
        int depCount = file.getDependencyCount();
        for (int pubIdx : file.getPublicDependencyList()) {
            if (pubIdx < 0 || pubIdx >= depCount) {
                throw new InvalidSchemaException(
                        subject, "invalid public_dependency index in '" + file.getName() + "'");
            }
        }
        for (int weakIdx : file.getWeakDependencyList()) {
            if (weakIdx < 0 || weakIdx >= depCount) {
                throw new InvalidSchemaException(
                        subject, "invalid weak_dependency index in '" + file.getName() + "'");
            }
        }
    }

    private static Map<String, FileDescriptor> linkAllFiles(
            String subject,
            Map<String, FileDescriptorProto> filesByName) throws InvalidSchemaException {
        Map<String, FileDescriptor> linked = new LinkedHashMap<>();
        for (FileDescriptorProto file : filesByName.values()) {
            linkFile(subject, file, filesByName, linked, new LinkedHashSet<>());
        }
        return linked;
    }

    private static FileDescriptor linkFile(
            String subject,
            FileDescriptorProto file,
            Map<String, FileDescriptorProto> filesByName,
            Map<String, FileDescriptor> linked,
            Set<String> visiting) throws InvalidSchemaException {
        FileDescriptor existing = linked.get(file.getName());
        if (existing != null) {
            return existing;
        }
        if (!visiting.add(file.getName())) {
            throw new InvalidSchemaException(
                    subject,
                    "cyclic dependency in FileDescriptorSet: "
                            + String.join(" -> ", visiting) + " -> " + file.getName());
        }
        FileDescriptor[] deps = new FileDescriptor[file.getDependencyCount()];
        for (int i = 0; i < file.getDependencyCount(); i++) {
            String depName = file.getDependency(i);
            FileDescriptor resolved = linked.get(depName);
            if (resolved == null) {
                FileDescriptorProto depProto = filesByName.get(depName);
                if (depProto != null) {
                    resolved = linkFile(subject, depProto, filesByName, linked, visiting);
                } else {
                    resolved = wellKnownDescriptor(depName);
                    if (resolved == null) {
                        throw new InvalidSchemaException(
                                subject,
                                "missing transitive import '" + depName
                                        + "' required by '" + file.getName() + "'");
                    }
                }
            }
            deps[i] = resolved;
        }
        FileDescriptor built;
        try {
            built = FileDescriptor.buildFrom(file, deps, false);
        } catch (DescriptorValidationException e) {
            throw new InvalidSchemaException(
                    subject,
                    "failed to link '" + file.getName() + "': " + e.getMessage(),
                    e);
        }
        visiting.remove(file.getName());
        linked.put(file.getName(), built);
        return built;
    }

    private static void verifyNoFqnConflicts(
            String subject,
            Map<String, FileDescriptorProto> filesByName) throws InvalidSchemaException {
        try {
            ProtoFqnConflictDetector.assertNoConflicts(filesByName);
        } catch (ProtoSchemaValidationException e) {
            throw new InvalidSchemaException(subject, e.getMessage(), e);
        }
    }

    private static String resolveEntryFile(
            String subject,
            String entryHint,
            Map<String, FileDescriptorProto> filesByName) throws InvalidSchemaException {
        if (!entryHint.isEmpty()) {
            if (!filesByName.containsKey(entryHint)) {
                throw new InvalidSchemaException(
                        subject,
                        "entry file '" + entryHint + "' is not present in FileDescriptorSet");
            }
            return entryHint;
        }
        if (filesByName.containsKey(subject)) {
            return subject;
        }
        if (filesByName.size() == 1) {
            return filesByName.keySet().iterator().next();
        }
        Set<String> imported = new HashSet<>();
        for (FileDescriptorProto file : filesByName.values()) {
            imported.addAll(file.getDependencyList());
        }
        List<String> roots = new ArrayList<>();
        for (String name : filesByName.keySet()) {
            if (!imported.contains(name)
                    && !(name.startsWith(WELL_KNOWN_PREFIX) && wellKnownDescriptor(name) != null)) {
                roots.add(name);
            }
        }
        if (roots.size() == 1) {
            return roots.getFirst();
        }
        throw new InvalidSchemaException(
                subject,
                "FileDescriptorSet contains multiple unreferenced root files " + roots
                        + "; specify the entry 'file' parameter");
    }

    static FileDescriptor wellKnownDescriptor(String fileName) {
        return switch (fileName) {
            case "google/protobuf/any.proto" -> Any.getDescriptor().getFile();
            case "google/protobuf/api.proto" -> Api.getDescriptor().getFile();
            case "google/protobuf/descriptor.proto" -> DescriptorProtos.getDescriptor();
            case "google/protobuf/duration.proto" -> Duration.getDescriptor().getFile();
            case "google/protobuf/empty.proto" -> Empty.getDescriptor().getFile();
            case "google/protobuf/field_mask.proto" -> FieldMask.getDescriptor().getFile();
            case "google/protobuf/source_context.proto" -> SourceContext.getDescriptor().getFile();
            case "google/protobuf/struct.proto" -> Struct.getDescriptor().getFile();
            case "google/protobuf/timestamp.proto" -> Timestamp.getDescriptor().getFile();
            case "google/protobuf/type.proto" -> Type.getDescriptor().getFile();
            case "google/protobuf/wrappers.proto" -> StringValue.getDescriptor().getFile();
            default -> null;
        };
    }
}
