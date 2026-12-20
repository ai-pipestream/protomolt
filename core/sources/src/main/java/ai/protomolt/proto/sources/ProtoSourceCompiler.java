package ai.protomolt.proto.sources;

import ai.protomolt.proto.descriptors.GoogleDescriptorLoader;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.squareup.wire.schema.CoreLoader;
import com.squareup.wire.schema.CoreLoaderKt;
import com.squareup.wire.schema.ErrorCollector;
import com.squareup.wire.schema.Linker;
import com.squareup.wire.schema.Loader;
import com.squareup.wire.schema.Location;
import com.squareup.wire.schema.ProtoFile;
import com.squareup.wire.schema.Schema;
import com.squareup.wire.schema.internal.SchemaEncoder;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import com.squareup.wire.schema.internal.parser.ProtoParser;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Compiles a {@link ProtoSourceSet} to runtime descriptors using Square Wire's schema library —
 * no {@code protoc} binary involved.
 *
 * <p>Sources are staged on an in-memory filesystem — compilation never touches disk — and
 * linked with Wire (which supplies the bundled {@code google/protobuf} imports;
 * {@code field_mask.proto}, which Wire does not bundle, is supplied here). The pipeline then
 * splits structure from options:</p>
 *
 * <ul>
 *   <li><b>Structure</b> is encoded by Wire's {@code SchemaEncoder} from an option-free twin of
 *   the sources ({@link OptionStrippingRewriter}). The encoder cannot be trusted with options:
 *   it keys an intermediate map by the option field's simple name (same-named extension families
 *   collide and only the last survives), and its option-value coercion has no map branch, so a
 *   single map-valued option (e.g. {@code labels} on the meta annotation family) aborts the
 *   whole encode with {@code "not implemented: map<...>"}. With options stripped it does the one
 *   job it is good at — message structure — and neither defect can fire.</li>
 *   <li><b>Options</b> are re-encoded from the linked model of the original sources
 *   ({@link LinkedOptionsRepair} + {@link LinkedOptionsEncoder}), whose {@code Options} maps are
 *   keyed by {@code ProtoMember} and fully intact.</li>
 * </ul>
 *
 * <p>The encoded files are built into linked {@link FileDescriptor}s; well-known-type imports
 * the encoder cannot supply are linked from protobuf-java's runtime by
 * {@link GoogleDescriptorLoader}'s fallback.</p>
 *
 * <p>Instances are stateless and thread-safe. This is the single compilation pipeline behind
 * every text-based descriptor source (schema-registry loaders, gatherers).</p>
 */
public final class ProtoSourceCompiler {

    /** {@code field_mask.proto} is a well-known import that Wire does not bundle. */
    private static final String FIELD_MASK_PATH = "google/protobuf/field_mask.proto";

    /** Wire bundles {@code descriptor.proto}; the option-encoder universe needs it on demand. */
    private static final String DESCRIPTOR_PROTO_PATH = "google/protobuf/descriptor.proto";

    private static final String SYNTHETIC_SOURCE_BASE = "/protos";
    private static final String SYNTHETIC_STRUCTURAL_BASE = "/structural";
    private static final String IRI_AUTHORITY_PREFIX = "://";

    private static final String FIELD_MASK_PROTO = """
            syntax = "proto3";
            package google.protobuf;
            message FieldMask {
              repeated string paths = 1;
            }
            """;

    /**
     * Returns {@code true} when {@code importPath} names a well-known runtime {@code .proto}
     * supplied directly by this compiler without needing an external gatherer or import map.
     *
     * @param importPath declared {@code .proto} import key
     * @return {@code true} if supplied by the compiler runtime
     */
    public static boolean isCompilerSuppliedImport(String importPath) {
        Objects.requireNonNull(importPath, "importPath");
        return FIELD_MASK_PATH.equals(importPath) || CoreLoaderKt.isWireRuntimeProto(importPath);
    }

    /**
     * Resolves transitive imports declared by {@code sources} through {@code importMap} (with
     * fail-closed file and SHA-256 verification) and compiles the resulting source set.
     *
     * @param sources   initial {@code .proto} sources
     * @param importMap offline import map supplying mapped transitive dependencies
     * @return compiled descriptor set and linked runtime file descriptors
     * @throws ImportMapException        if any referenced mapped file is missing, invalid, or tampered
     * @throws ProtoCompilationException on parse or link failure, unresolvable imports, or conflicts
     */
    public CompiledProtos compile(ProtoSourceSet sources, ImportMap importMap)
            throws ProtoCompilationException {
        Objects.requireNonNull(sources, "sources");
        Objects.requireNonNull(importMap, "importMap");
        if (sources.isEmpty()) {
            return new CompiledProtos(FileDescriptorSet.getDefaultInstance(), List.of(), Map.of());
        }
        ProtoSourceSet resolved;
        try {
            resolved = sources.resolveImports(importMap);
        } catch (IllegalStateException e) {
            throw new ProtoCompilationException(
                    "Conflicting proto sources while resolving import map: " + e.getMessage(), e);
        }
        return compile(resolved);
    }

    /**
     * Compiles every file in the set plus the imports Wire can supply.
     *
     * @throws ProtoCompilationException on parse or link failure, unresolvable imports,
     *         or unsafe source paths
     */
    public CompiledProtos compile(ProtoSourceSet sources) throws ProtoCompilationException {
        Objects.requireNonNull(sources, "sources");
        if (sources.isEmpty()) {
            return new CompiledProtos(FileDescriptorSet.getDefaultInstance(), List.of(), Map.of());
        }
        List<ProtoFile> originalFiles = parseSources(sources, SYNTHETIC_SOURCE_BASE, false);
        Schema linked = linkProtoFiles(originalFiles);
        List<ProtoFile> structuralFiles = parseSources(sources, SYNTHETIC_STRUCTURAL_BASE, true);
        Schema structural = linkProtoFiles(structuralFiles);
        Map<String, FileDescriptorProto> protos = new LinkedHashMap<>();
        SchemaEncoder encoder = new SchemaEncoder(structural);
        for (String path : sources.paths()) {
            encodeWithDependencies(path, structural, encoder, protos);
        }
        FileDescriptorSet set = repairOptions(linked, protos);
        return linkDescriptors(sources, set);
    }

    private static List<ProtoFile> parseSources(
            ProtoSourceSet sources,
            String base,
            boolean stripOptions) throws ProtoCompilationException {
        boolean needsFieldMask = !sources.contains(FIELD_MASK_PATH);
        List<ProtoFile> files = new ArrayList<>(sources.size() + (needsFieldMask ? 1 : 0));
        for (ProtoSource source : sources.sources()) {
            validateSourcePath(source);
            String text = stripOptions
                    ? OptionStrippingRewriter.strip(source.path(), source.content())
                    : source.content();
            files.add(parseProtoFile(base, source.path(), text, source.content()));
        }
        if (needsFieldMask) {
            files.add(parseProtoFile(base, FIELD_MASK_PATH, FIELD_MASK_PROTO, FIELD_MASK_PROTO));
        }
        return files;
    }

    private static ProtoFile parseProtoFile(
            String base,
            String path,
            String content,
            String originalContent) throws ProtoCompilationException {
        try {
            Location location = Location.get(base, path);
            ProtoFileElement element = restoreAuthoredImports(
                    ProtoParser.Companion.parse(location, content),
                    originalContent);
            return ProtoFile.Companion.get(element);
        } catch (RuntimeException e) {
            throw new ProtoCompilationException(
                    "Failed to parse " + path + (e.getMessage() == null ? "" : ": " + e.getMessage()), e);
        }
    }

    /**
     * Wire's {@code ProtoParser} passes import strings through {@code okio.Path}, which collapses
     * {@code "://"} in IRI imports to {@code ":/"}. Restores exact authored import strings before
     * linking so IRI-keyed sources match verbatim.
     */
    private static ProtoFileElement restoreAuthoredImports(
            ProtoFileElement element,
            String originalContent) {
        if (originalContent.indexOf(IRI_AUTHORITY_PREFIX) < 0) {
            return element;
        }
        List<String> authored = ProtoImports.of(originalContent);
        if (authored.isEmpty()) {
            return element;
        }
        Map<String, String> collapsedToAuthored = HashMap.newHashMap(authored.size());
        for (String imp : authored) {
            collapsedToAuthored.putIfAbsent(collapseConsecutiveSlashes(imp), imp);
        }
        return new ProtoFileElement(
                element.getLocation(),
                element.getPackageName(),
                element.getSyntax(),
                remapImports(element.getImports(), collapsedToAuthored),
                remapImports(element.getPublicImports(), collapsedToAuthored),
                remapImports(element.getWeakImports(), collapsedToAuthored),
                element.getTypes(),
                element.getServices(),
                element.getExtendDeclarations(),
                element.getOptions());
    }

    private static List<String> remapImports(
            List<String> parsedImports,
            Map<String, String> collapsedToAuthored) {
        if (parsedImports.isEmpty()) {
            return parsedImports;
        }
        List<String> remapped = new ArrayList<>(parsedImports.size());
        for (String imp : parsedImports) {
            remapped.add(collapsedToAuthored.getOrDefault(imp, imp));
        }
        return remapped;
    }

    private static String collapseConsecutiveSlashes(String value) {
        StringBuilder out = new StringBuilder(value.length());
        boolean prevSlash = false;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (c == '/') {
                if (!prevSlash) {
                    out.append(c);
                }
                prevSlash = true;
            } else {
                out.append(c);
                prevSlash = false;
            }
        }
        return out.toString();
    }

    private static Schema linkProtoFiles(List<ProtoFile> files) throws ProtoCompilationException {
        try {
            ErrorCollector errors = new ErrorCollector();
            Linker linker = new Linker(new RuntimeProtoLoader(errors), errors, false, true);
            Schema schema = linker.link(files);
            errors.throwIfNonEmpty();
            return schema;
        } catch (Exception e) {
            throw new ProtoCompilationException("Failed to link proto sources: " + e.getMessage(), e);
        }
    }

    private static void validateSourcePath(ProtoSource source) throws ProtoCompilationException {
        String path = source.path();
        if (!isSafeImportKey(path)) {
            throw new ProtoCompilationException(
                    "Unsafe source path: " + path + " (origin: " + source.origin() + ")");
        }
    }

    private static boolean isSafeImportKey(String path) {
        if (path.isBlank()
                || path.indexOf('\0') >= 0
                || path.indexOf('\\') >= 0
                || path.startsWith("/")
                || path.endsWith("/")) {
            return false;
        }
        int schemeSep = path.indexOf(IRI_AUTHORITY_PREFIX);
        if (schemeSep > 0) {
            if (!isValidScheme(path, schemeSep)) {
                return false;
            }
            int authorityStart = schemeSep + IRI_AUTHORITY_PREFIX.length();
            if (authorityStart >= path.length()) {
                return false;
            }
            int firstSlash = path.indexOf('/', authorityStart);
            String authority = firstSlash < 0
                    ? path.substring(authorityStart)
                    : path.substring(authorityStart, firstSlash);
            if (authority.isEmpty() || ".".equals(authority) || "..".equals(authority)) {
                return false;
            }
            if (firstSlash < 0) {
                return true;
            }
            return hasSafeSlashSegments(path, firstSlash + 1);
        }
        return hasSafeSlashSegments(path, 0);
    }

    private static boolean isValidScheme(String text, int end) {
        char first = text.charAt(0);
        if (!isAsciiLetter(first)) {
            return false;
        }
        for (int i = 1; i < end; i++) {
            char c = text.charAt(i);
            boolean valid = isAsciiLetter(c)
                    || (c >= '0' && c <= '9')
                    || c == '+'
                    || c == '-'
                    || c == '.';
            if (!valid) {
                return false;
            }
        }
        return true;
    }

    private static boolean isAsciiLetter(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
    }

    private static boolean hasSafeSlashSegments(String text, int start) {
        if (start >= text.length()) {
            return false;
        }
        int segStart = start;
        for (int i = start; i <= text.length(); i++) {
            if (i == text.length() || text.charAt(i) == '/') {
                int segLen = i - segStart;
                if (segLen == 0) {
                    return false;
                }
                if (segLen == 1 && text.charAt(segStart) == '.') {
                    return false;
                }
                if (segLen == 2
                        && text.charAt(segStart) == '.'
                        && text.charAt(segStart + 1) == '.') {
                    return false;
                }
                segStart = i + 1;
            }
        }
        return true;
    }

    private record RuntimeProtoLoader(ErrorCollector errors) implements Loader {

        @Override
        public ProtoFile load(String path) {
            if (CoreLoaderKt.isWireRuntimeProto(path)) {
                return CoreLoader.INSTANCE.load(path);
            }
            errors.plusAssign("unable to find " + path);
            return ProtoFile.Companion.get(ProtoFileElement.Companion.empty(path));
        }

        @Override
        public Loader withErrors(ErrorCollector nextErrors) {
            return new RuntimeProtoLoader(nextErrors);
        }
    }

    /**
     * Encodes {@code path} and, transitively, every import Wire has a linked file for. Imports
     * Wire cannot supply (well-known types resolved from protobuf-java's runtime) are left to
     * {@link GoogleDescriptorLoader}'s well-known-type fallback.
     */
    private static void encodeWithDependencies(String path, Schema schema, SchemaEncoder encoder,
                                               Map<String, FileDescriptorProto> out)
            throws ProtoCompilationException {
        if (out.containsKey(path)) {
            return;
        }
        ProtoFile protoFile = schema.protoFile(path);
        if (protoFile == null) {
            return;
        }
        FileDescriptorProto proto;
        try {
            proto = FileDescriptorProto.parseFrom(encoder.encode(protoFile).toByteArray());
        } catch (IOException | RuntimeException e) {
            // SchemaEncoder also throws raw runtime exceptions on structures it does not
            // support; compile failures must surface as ProtoCompilationException either way.
            throw new ProtoCompilationException("Failed to encode " + path
                    + (e.getMessage() == null ? "" : ": " + e.getMessage()), e);
        }
        out.put(path, proto);
        for (String dependency : proto.getDependencyList()) {
            encodeWithDependencies(dependency, schema, encoder, out);
        }
    }

    /**
     * Writes every element's options from Wire's linked model into the option-free structural
     * set and returns the completed set.
     *
     * <p>The structural encode carries no options at all (see
     * {@link OptionStrippingRewriter}), so this pass is the single source of every option
     * payload in the compiled set — standard options ({@code java_package},
     * {@code deprecated}, ...) and custom extensions alike. The linked {@code Options} maps are
     * keyed by {@code ProtoMember} and fully intact; {@link LinkedOptionsRepair} walks the
     * model and the encoded tree in parallel and sets each non-empty options payload with bytes
     * re-encoded by {@link LinkedOptionsEncoder}. Extension descriptors resolve against
     * {@link FileDescriptor}s built from the encoded structure, which is already correct.</p>
     */
    private static FileDescriptorSet repairOptions(Schema schema, Map<String, FileDescriptorProto> protos)
            throws ProtoCompilationException {
        Map<String, FileDescriptorProto> universe = new LinkedHashMap<>(protos);
        if (!universe.containsKey(DESCRIPTOR_PROTO_PATH)) {
            // The option encoder builds options messages against the same descriptor universe as
            // the extension definitions, so it needs the google.protobuf.*Options types even
            // when no source imports descriptor.proto. Wire bundles the file and links it
            // whenever any option exists (linking options requires it); when it is absent no
            // element carries options and the encoder never looks the types up.
            ProtoFile descriptorFile = schema.protoFile(DESCRIPTOR_PROTO_PATH);
            if (descriptorFile != null) {
                universe.put(DESCRIPTOR_PROTO_PATH, encodeFile(schema, descriptorFile));
            }
        }
        FileDescriptorSet structural = FileDescriptorSet.newBuilder().addAllFile(universe.values()).build();
        LinkedOptionsEncoder optionsEncoder;
        try {
            optionsEncoder = LinkedOptionsEncoder.over(GoogleDescriptorLoader.fromDescriptorSet(structural));
        } catch (Exception e) {
            throw new ProtoCompilationException("Failed to build descriptors for option repair", e);
        }
        Map<String, FileDescriptorProto> repaired = new LinkedHashMap<>();
        for (Map.Entry<String, FileDescriptorProto> entry : protos.entrySet()) {
            ProtoFile protoFile = schema.protoFile(entry.getKey());
            repaired.put(entry.getKey(), protoFile == null
                    ? entry.getValue()
                    : LinkedOptionsRepair.repair(protoFile, entry.getValue(), optionsEncoder));
        }
        return FileDescriptorSet.newBuilder().addAllFile(repaired.values()).build();
    }

    /** Encodes one linked file with {@code SchemaEncoder} (used for Wire-bundled files whose
     *  structure the option-encoder universe needs but which no source imported). */
    private static FileDescriptorProto encodeFile(Schema schema, ProtoFile protoFile)
            throws ProtoCompilationException {
        try {
            return FileDescriptorProto.parseFrom(
                    new SchemaEncoder(schema).encode(protoFile).toByteArray());
        } catch (IOException | RuntimeException e) {
            throw new ProtoCompilationException("Failed to encode " + protoFile.getLocation().getPath()
                    + (e.getMessage() == null ? "" : ": " + e.getMessage()), e);
        }
    }

    private static CompiledProtos linkDescriptors(ProtoSourceSet sources, FileDescriptorSet set)
            throws ProtoCompilationException {
        List<FileDescriptor> descriptors;
        try {
            descriptors = GoogleDescriptorLoader.fromDescriptorSet(set);
        } catch (Exception e) {
            throw new ProtoCompilationException("Failed to build descriptors: " + e.getMessage(), e);
        }
        Map<String, FileDescriptor> byPath = new HashMap<>();
        for (FileDescriptor descriptor : descriptors) {
            byPath.put(descriptor.getName(), descriptor);
        }
        for (String path : sources.paths()) {
            if (!byPath.containsKey(path)) {
                throw new ProtoCompilationException("Compiled set does not contain " + path);
            }
        }
        return new CompiledProtos(set, descriptors, byPath);
    }

}
