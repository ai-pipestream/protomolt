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
import com.google.protobuf.DescriptorProtos.SourceCodeInfo;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FieldDescriptor;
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

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Strict validator and linker for binary {@link FileDescriptorSet} registrations.
 *
 * <p>Rejects empty or oversized payloads, malformed wire bytes, structural unknown fields outside
 * {@code *Options} extension containers, missing or unsafe file names (absolute, dotted or with
 * control characters), duplicate file names, illegal protobuf identifiers, proto2 {@code group}
 * and editions delimited fields, extension range options, unknown syntaxes and editions,
 * duplicate or cyclic imports, missing transitive imports, linkage failures under
 * {@code FileDescriptor.buildFrom(..., false)}, cross-file FQN redefinition conflicts, ambiguous
 * multi-root entry files, and files whose text protoc would not compile. Files are
 * linked iteratively in topological order, so neither a long import chain nor a cycle can exhaust
 * the stack; a set over {@link #MAX_FILES} files or with an import chain deeper than
 * {@link #MAX_IMPORT_DEPTH} files is refused.</p>
 *
 * <p>Every file in the set is validated and linked, and the exact bytes are kept. The schema
 * itself is the entry file's transitive import closure:
 * {@link ValidatedDescriptorSet#linkedFiles()} and {@link ValidatedDescriptorSet#parsedSet()} hold
 * only the files the entry file reaches, {@code import option} included, so a file the entry never
 * imports is not rendered, compared for compatibility or federated.</p>
 *
 * <p>Proto2 {@code group} fields, and editions fields whose resolved {@code message_encoding} is
 * {@code DELIMITED}, are refused rather than rendered: the deterministic {@code .proto} renderer
 * cannot emit them without silent field loss (the text toolchain's linker rejects {@code group}
 * syntax), so accepting them would corrupt the binary-to-text decomposition path used when
 * federating to text-only peers. The check reads the linked field type, which has the edition's
 * features applied; the raw type of a delimited field is still {@code TYPE_MESSAGE}.</p>
 */
public final class BinaryDescriptorValidator {

    private static final String WELL_KNOWN_PREFIX = "google/protobuf/";

    /** Most files one registered descriptor set may carry. */
    public static final int MAX_FILES = 4096;

    /** Longest import chain, counted in files from the entry file down, a set may carry. */
    public static final int MAX_IMPORT_DEPTH = 256;

    /**
     * Validated binary descriptor-set payload with linked descriptors and resolved entry metadata.
     *
     * @param parsedSet        parsed files of the entry file's transitive import closure, in
     *                         payload order
     * @param linkedFiles      linked {@link FileDescriptor}s of the entry file's transitive import
     *                         closure, in dependency-first order
     * @param artifact         resolved entry file, fingerprints, and exact raw bytes
     * @param entrySchemaText  deterministic {@code .proto} source text of {@code entryFile}
     * @param renderedFiles    deterministic {@code .proto} source text of every closure file that
     *                         is not a bundled well-known file (the entry file always included),
     *                         in dependency-first order
     */
    public record ValidatedDescriptorSet(
            FileDescriptorSet parsedSet,
            Map<String, FileDescriptor> linkedFiles,
            DescriptorRegistrationResult.Artifact artifact,
            String entrySchemaText,
            Map<String, String> renderedFiles) {

        public ValidatedDescriptorSet {
            Objects.requireNonNull(parsedSet, "parsedSet");
            // Keep the dependency-first order: decomposition labels each file's imports from the
            // files already visited, so an unordered copy would mislabel references.
            linkedFiles = Collections.unmodifiableMap(
                    new LinkedHashMap<>(Objects.requireNonNull(linkedFiles, "linkedFiles")));
            Objects.requireNonNull(artifact, "artifact");
            Objects.requireNonNull(entrySchemaText, "entrySchemaText");
            renderedFiles = Collections.unmodifiableMap(
                    new LinkedHashMap<>(Objects.requireNonNull(renderedFiles, "renderedFiles")));
        }

        /** Builds a self-contained {@link ProtoSourceSet} of the rendered closure files. */
        public ProtoSourceSet toProtoSourceSet(String origin) {
            ProtoSourceSet.Builder builder = ProtoSourceSet.builder();
            for (Map.Entry<String, String> entry : renderedFiles.entrySet()) {
                builder.add(entry.getKey(), entry.getValue(), origin);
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
        if (parsed.getFileCount() > MAX_FILES) {
            throw new InvalidSchemaException(
                    subject,
                    "descriptor set carries " + parsed.getFileCount() + " files, over the limit of "
                            + MAX_FILES + "; register the entry file's import closure only");
        }

        Map<String, FileDescriptorProto> filesByName = indexAndValidateFiles(subject, parsed);
        Map<String, FileDescriptor> linked = linkAllFiles(subject, filesByName);
        rejectGroups(subject, linked.values());
        verifyNoFqnConflicts(subject, filesByName);

        String entryFile = resolveEntryFile(subject, entryHint, filesByName);
        Map<String, FileDescriptor> closure = entryClosure(entryFile, linked);
        FileDescriptorSet.Builder closureSet = FileDescriptorSet.newBuilder();
        for (FileDescriptorProto file : parsed.getFileList()) {
            if (closure.containsKey(file.getName())) {
                closureSet.addFile(file);
            }
        }
        Map<String, String> rendered = renderClosure(subject, entryFile, closure);
        String entrySchemaText = rendered.get(entryFile);
        String sha256 = DescriptorSetArtifacts.sha256(rawBytes);
        String canonicalFingerprint = DescriptorFingerprints.fingerprint(parsed);
        DescriptorRegistrationResult.Artifact artifact = new DescriptorRegistrationResult.Artifact(
                entryFile, sha256, canonicalFingerprint, rawBytes);
        return new ValidatedDescriptorSet(
                closureSet.build(), closure, artifact, entrySchemaText, rendered);
    }

    /**
     * Renders every closure file except bundled well-known files (the entry file always), so an
     * option or construct the renderer cannot write, or protoc would not compile, fails the
     * registration instead of a later federation or compile. protobuf-java links more than protoc
     * accepts; {@link ProtocSchemaRules} and {@link ProtocSymbolTable} have the difference.
     */
    private static Map<String, String> renderClosure(
            String subject,
            String entryFile,
            Map<String, FileDescriptor> closure) throws InvalidSchemaException {
        Map<String, String> rendered = new LinkedHashMap<>();
        DescriptorUniverse universe = new DescriptorUniverse(closure.values());
        try {
            ProtocSymbolTable.check(universe.files());
        } catch (IllegalArgumentException e) {
            throw new InvalidSchemaException(subject,
                    "'" + entryFile + "' and its imports do not compile together: " + e.getMessage(), e);
        }
        for (Map.Entry<String, FileDescriptor> entry : closure.entrySet()) {
            String name = entry.getKey();
            if (!name.equals(entryFile)
                    && name.startsWith(WELL_KNOWN_PREFIX) && wellKnownDescriptor(name) != null) {
                continue;
            }
            try {
                rendered.put(name, DescriptorProtoPrinter.print(
                        entry.getValue(), universe, name.equals(entryFile)));
            } catch (IllegalArgumentException e) {
                throw new InvalidSchemaException(
                        subject,
                        "cannot render '" + name + "' as .proto text: " + e.getMessage(),
                        e);
            }
        }
        return rendered;
    }

    /**
     * Returns the files {@code entryFile} reaches through its imports (itself included), keeping
     * the dependency-first order of {@code linked}. Bundled well-known files that the set does not
     * carry are not part of the closure.
     */
    private static Map<String, FileDescriptor> entryClosure(
            String entryFile, Map<String, FileDescriptor> linked) {
        Set<String> reached = new HashSet<>();
        ArrayDeque<FileDescriptor> pending = new ArrayDeque<>();
        pending.push(linked.get(entryFile));
        reached.add(entryFile);
        while (!pending.isEmpty()) {
            FileDescriptor file = pending.pop();
            for (String name : importsOf(file.toProto())) {
                FileDescriptor dep = linked.get(name);
                if (dep != null && reached.add(name)) {
                    pending.push(dep);
                }
            }
        }
        Map<String, FileDescriptor> closure = new LinkedHashMap<>();
        for (Map.Entry<String, FileDescriptor> entry : linked.entrySet()) {
            if (reached.contains(entry.getKey())) {
                closure.put(entry.getKey(), entry.getValue());
            }
        }
        return closure;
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
            requireKnownEdition(subject, file); // the identifier check links the file already
            validateIdentifiers(subject, name, file);
            validateDependencyDeclarations(subject, file);
        }
        return files;
    }

    private static void validateSafeProtoPath(String subject, String path)
            throws InvalidSchemaException {
        for (int i = 0; i < path.length(); i++) {
            if (Character.isISOControl(path.charAt(i))) {
                // Name the code point, not the raw path: a line break would split the message.
                throw new InvalidSchemaException(
                        subject,
                        "descriptor file path carries control character U+"
                                + HexFormat.of().withUpperCase().toHexDigits(path.charAt(i))
                                + " at index " + i);
            }
        }
        if (path.startsWith("/") || path.endsWith("/") || path.indexOf('\\') >= 0) {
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
        if (!file.getSourceCodeInfo().getUnknownFields().isEmpty()) {
            throw new InvalidSchemaException(
                    subject, "disallowed unknown fields on source code info in '" + fileName + "'");
        }
        for (SourceCodeInfo.Location location : file.getSourceCodeInfo().getLocationList()) {
            if (!location.getUnknownFields().isEmpty()) {
                throw new InvalidSchemaException(
                        subject,
                        "disallowed unknown fields on a source location in '" + fileName + "'");
            }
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
        for (DescriptorProto.ExtensionRange range : message.getExtensionRangeList()) {
            if (!range.getUnknownFields().isEmpty()) {
                throw new InvalidSchemaException(
                        subject,
                        "disallowed unknown fields on extension range in '" + fileName + "'");
            }
            if (!range.getOptions().toByteString().isEmpty()
                    && wellKnownDescriptor(fileName) == null) {
                // The text compiler carries no extension range options, so a text
                // registration would drop them without a word. Refuse here instead.
                // An imported descriptor.proto declares its own ranges and is not rewritten as text.
                throw new InvalidSchemaException(
                        subject,
                        "extension range options are not supported in '" + fileName + "'");
            }
        }
        for (DescriptorProto.ReservedRange range : message.getReservedRangeList()) {
            if (!range.getUnknownFields().isEmpty()) {
                throw new InvalidSchemaException(
                        subject,
                        "disallowed unknown fields on reserved range in '" + fileName + "'");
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
        for (EnumDescriptorProto.EnumReservedRange range : enumProto.getReservedRangeList()) {
            if (!range.getUnknownFields().isEmpty()) {
                throw new InvalidSchemaException(
                        subject,
                        "disallowed unknown fields on enum reserved range in '" + fileName + "'");
            }
        }
    }

    private static void requireKnownEdition(String subject, FileDescriptorProto file)
            throws InvalidSchemaException {
        try {
            ProtocSchemaRules.editionOf(file);
        } catch (IllegalArgumentException e) {
            throw new InvalidSchemaException(subject, e.getMessage(), e);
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

    private static void rejectGroups(String subject, Collection<FileDescriptor> files)
            throws InvalidSchemaException {
        for (FileDescriptor file : files) {
            for (Descriptor message : file.getMessageTypes()) {
                rejectMessageGroups(subject, message);
            }
            for (FieldDescriptor ext : file.getExtensions()) {
                rejectGroupField(subject, ext);
            }
        }
    }

    private static void rejectMessageGroups(String subject, Descriptor message)
            throws InvalidSchemaException {
        for (FieldDescriptor field : message.getFields()) {
            rejectGroupField(subject, field);
        }
        for (FieldDescriptor ext : message.getExtensions()) {
            rejectGroupField(subject, ext);
        }
        for (Descriptor nested : message.getNestedTypes()) {
            rejectMessageGroups(subject, nested);
        }
    }

    private static void rejectGroupField(String subject, FieldDescriptor field)
            throws InvalidSchemaException {
        if (field.getType() != FieldDescriptor.Type.GROUP) {
            return;
        }
        String where = "(field '" + field.getName() + "' in '" + field.getFile().getName() + "')";
        if (field.toProto().getType() == FieldDescriptorProto.Type.TYPE_GROUP) {
            throw new InvalidSchemaException(
                    subject,
                    "proto2 'group' fields are not supported " + where
                            + "; remove the group or register a group-free equivalent");
        }
        throw new InvalidSchemaException(
                subject,
                "delimited message encoding is not supported " + where
                        + "; use message_encoding = LENGTH_PREFIXED");
    }

    private static void validateDependencyDeclarations(String subject, FileDescriptorProto file)
            throws InvalidSchemaException {
        Set<String> seenDeps = new HashSet<>();
        for (String dep : importsOf(file)) {
            if (dep.isBlank()) {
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

    /**
     * Links every file in topological order (Kahn's algorithm), so no recursion depth grows with
     * the import chain. Imports outside the set must be bundled well-known files. Files left over
     * once no file is ready form an import cycle; a chain longer than {@link #MAX_IMPORT_DEPTH}
     * files is refused.
     */
    private static Map<String, FileDescriptor> linkAllFiles(
            String subject,
            Map<String, FileDescriptorProto> filesByName) throws InvalidSchemaException {
        Map<String, Integer> unlinkedDeps = new LinkedHashMap<>();
        Map<String, List<String>> dependents = new HashMap<>();
        ArrayDeque<String> ready = new ArrayDeque<>();
        for (FileDescriptorProto file : filesByName.values()) {
            int inSet = 0;
            for (String dep : importsOf(file)) {
                if (filesByName.containsKey(dep)) {
                    inSet++;
                    dependents.computeIfAbsent(dep, key -> new ArrayList<>()).add(file.getName());
                } else if (wellKnownDescriptor(dep) == null) {
                    throw new InvalidSchemaException(
                            subject,
                            "missing transitive import '" + dep
                                    + "' required by '" + file.getName() + "'"
                                    + (file.getOptionDependencyList().contains(dep)
                                            ? " for its options; protoc writes such a file only for"
                                                    + " the files it compiles, so name '"
                                                    + file.getName() + "' on its command line too"
                                            : ""));
                }
            }
            unlinkedDeps.put(file.getName(), inSet);
            if (inSet == 0) {
                ready.add(file.getName());
            }
        }

        Map<String, FileDescriptor> linked = new LinkedHashMap<>();
        Map<String, Integer> depth = new HashMap<>();
        while (!ready.isEmpty()) {
            String name = ready.poll();
            FileDescriptorProto file = filesByName.get(name);
            FileDescriptor[] deps = new FileDescriptor[file.getDependencyCount()];
            int fileDepth = 1;
            for (int i = 0; i < file.getDependencyCount(); i++) {
                String depName = file.getDependency(i);
                FileDescriptor resolved = linked.get(depName);
                deps[i] = resolved == null ? wellKnownDescriptor(depName) : resolved;
            }
            for (String depName : importsOf(file)) {
                if (linked.containsKey(depName)) {
                    fileDepth = Math.max(fileDepth, depth.get(depName) + 1);
                }
            }
            if (fileDepth > MAX_IMPORT_DEPTH) {
                throw new InvalidSchemaException(
                        subject,
                        "import chain through '" + name + "' is deeper than "
                                + MAX_IMPORT_DEPTH + " files");
            }
            try {
                linked.put(name, FileDescriptor.buildFrom(file, deps, false));
            } catch (DescriptorValidationException | IllegalArgumentException e) {
                // The library reports a feature or edition it cannot resolve as an argument error.
                throw new InvalidSchemaException(
                        subject, "failed to link '" + name + "': " + e.getMessage(), e);
            }
            depth.put(name, fileDepth);
            for (String dependent : dependents.getOrDefault(name, List.of())) {
                if (unlinkedDeps.merge(dependent, -1, Integer::sum) == 0) {
                    ready.add(dependent);
                }
            }
        }

        if (linked.size() < filesByName.size()) {
            List<String> cyclic = new ArrayList<>();
            for (String name : filesByName.keySet()) {
                if (!linked.containsKey(name)) {
                    cyclic.add(name);
                }
            }
            throw new InvalidSchemaException(
                    subject, "cyclic dependency in FileDescriptorSet among " + cyclic);
        }
        return linked;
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

    /**
     * Returns the entry file a registration of {@code rawBytes} records, without validating the
     * rest of the set, so a repeated request that names no entry file can be compared with what
     * the first one resolved to.
     *
     * @param subject            target subject name
     * @param rawBytes           raw serialized {@link FileDescriptorSet} bytes
     * @param requestedEntryFile explicit entry file name, or empty for automatic root selection
     * @return the entry file name
     * @throws InvalidSchemaException if the bytes do not parse, the named file is not in the set,
     *                                or no single root file exists
     */
    public static String resolveEntryFile(
            String subject,
            ByteString rawBytes,
            String requestedEntryFile) throws InvalidSchemaException {
        Map<String, FileDescriptorProto> filesByName = new LinkedHashMap<>();
        for (FileDescriptorProto file : parseStrictEnvelope(subject, rawBytes).getFileList()) {
            filesByName.put(file.getName(), file);
        }
        return resolveEntryFile(subject, requestedEntryFile, filesByName);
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
            imported.addAll(importsOf(file));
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

    /**
     * Returns every file {@code file} imports, the ones it imports for their options only last.
     * protobuf-java does not link the latter to the descriptor, but the text names them and its
     * custom options are declared there.
     */
    static List<String> importsOf(FileDescriptorProto file) {
        if (file.getOptionDependencyCount() == 0) {
            return file.getDependencyList();
        }
        List<String> imports = new ArrayList<>(file.getDependencyList());
        imports.addAll(file.getOptionDependencyList());
        return imports;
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
