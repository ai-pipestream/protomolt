package ai.protomolt.proto.sources;

import ai.protomolt.proto.descriptors.GoogleDescriptorLoader;
import com.google.common.jimfs.Configuration;
import com.google.common.jimfs.Jimfs;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.squareup.wire.schema.CoreLoader;
import com.squareup.wire.schema.CoreLoaderKt;
import com.squareup.wire.schema.Location;
import com.squareup.wire.schema.ProtoFile;
import com.squareup.wire.schema.Schema;
import com.squareup.wire.schema.SchemaLoader;
import com.squareup.wire.schema.internal.SchemaEncoder;

import java.io.IOException;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Compiles a {@link ProtoSourceSet} to runtime descriptors using Square Wire's schema library,
 * with no {@code protoc} binary required.
 *
 * <p>Standard relative {@code .proto} sets are staged on an in-memory filesystem so compilation
 * never touches disk, and linked with Wire's {@link SchemaLoader} (which supplies the bundled
 * {@code google/protobuf} imports; {@code field_mask.proto}, which Wire does not bundle, is
 * supplied here). Source sets that declare schema or ontology IRI paths or imports (containing
 * {@code "://"}) link in memory through {@link IriProtoSourceLinker} so IRI keys are preserved
 * verbatim rather than collapsed by path normalization. Both paths then split structure from
 * options:</p>
 *
 * <ul>
 *   <li><b>Structure</b> is encoded by Wire's {@code SchemaEncoder} from an option-free twin of
 *   the sources ({@link OptionStrippingRewriter}). The encoder cannot be trusted with options:
 *   it keys an intermediate map by the option field's simple name (same-named extension families
 *   collide and only the last survives), and its option-value coercion has no map branch, so a
 *   single map-valued option (e.g. {@code labels} on the meta annotation family) aborts the
 *   whole encode with {@code "not implemented: map<...>"}. With options stripped it handles
 *   message structure cleanly and neither defect can fire.</li>
 *   <li><b>Options</b> are re-encoded from the linked model of the original sources
 *   ({@link LinkedOptionsRepair} + {@link LinkedOptionsEncoder}), whose {@code Options} maps are
 *   keyed by {@code ProtoMember} and fully intact.</li>
 *   <li><b>Reserved numbers and names</b> and the {@code json_name} of a field are written by
 *   {@link EncodedFileCompletion}, because the encoder leaves them out.</li>
 * </ul>
 *
 * <p>Before all of this {@link SourceStaging} rewrites the string literals and some option names of
 * the sources, because Wire reads them differently from {@code protoc}.</p>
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
    static final String FIELD_MASK_PATH = "google/protobuf/field_mask.proto";

    static final String FIELD_MASK_PROTO = """
            syntax = "proto3";
            package google.protobuf;
            message FieldMask {
              repeated string paths = 1;
            }
            """;

    /** Wire bundles {@code descriptor.proto}; the option-encoder universe needs it on demand. */
    static final String DESCRIPTOR_PROTO_PATH = "google/protobuf/descriptor.proto";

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
     * Returns the plain, public and weak imports declared by the copy of {@code importPath} that
     * the compiler supplies. They become part of the compiled output too, so an import map has to be asked for them.
     *
     * @param importPath path the compiler looks up
     * @return declared imports, empty when the compiler supplies no such file
     */
    public static List<String> importsOfCompilerSupplied(String importPath) {
        Objects.requireNonNull(importPath, "importPath");
        if (!CoreLoaderKt.isWireRuntimeProto(importPath)) {
            return List.of();
        }
        ProtoFile bundled = CoreLoader.INSTANCE.load(importPath);
        List<String> imports = new ArrayList<>(bundled.getImports());
        imports.addAll(bundled.getPublicImports());
        imports.addAll(bundled.getWeakImports());
        return List.copyOf(imports);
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
        } catch (ProtoSourceConflictException e) {
            throw new ProtoCompilationException(
                    "Conflicting proto sources while resolving import map: " + e.getMessage(), e);
        }
        return compile(resolved);
    }

    /**
     * Compiles every file in the set plus the imports Wire can supply.
     *
     * @param sources {@code .proto} source set to compile
     * @return compiled descriptor set and linked runtime file descriptors
     * @throws ProtoCompilationException on parse or link failure, unresolvable imports,
     *         or unsafe source paths
     */
    public CompiledProtos compile(ProtoSourceSet sources) throws ProtoCompilationException {
        Objects.requireNonNull(sources, "sources");
        if (sources.isEmpty()) {
            return new CompiledProtos(FileDescriptorSet.getDefaultInstance(), List.of(), Map.of());
        }
        ProtoSourceSet staged = SourceStaging.stage(sources);
        if (IriProtoSourceLinker.requiresIriResolution(staged)) {
            Schema linked = IriProtoSourceLinker.link(staged, false);
            Schema structural = IriProtoSourceLinker.link(staged, true);
            return encodeAndLinkDescriptors(staged, linked, structural);
        }
        try (FileSystem memory = Jimfs.newFileSystem(Configuration.unix())) {
            Path dir = memory.getPath("/protos");
            writeSources(staged, dir);
            Schema linked = link(memory, dir);
            Path structuralDir = memory.getPath("/structural");
            writeStructuralSources(staged, structuralDir);
            Schema structural = link(memory, structuralDir);
            return encodeAndLinkDescriptors(staged, linked, structural);
        } catch (IOException e) {
            throw new ProtoCompilationException("Failed to stage sources in memory", e);
        }
    }

    private static CompiledProtos encodeAndLinkDescriptors(
            ProtoSourceSet sources,
            Schema linked,
            Schema structural) throws ProtoCompilationException {
        Map<String, FileDescriptorProto> protos = new LinkedHashMap<>();
        SchemaEncoder encoder = new SchemaEncoder(structural);
        for (String path : sources.paths()) {
            encodeWithDependencies(path, structural, encoder, protos);
        }
        FileDescriptorSet set = complete(sources, linked, structural, protos);
        return linkDescriptors(sources, set);
    }

    /**
     * Writes the option-free twin of every source: same structure, no option statements, so
     * {@code SchemaEncoder} never sees an option payload. Standard options
     * ({@code java_package}, {@code deprecated}, ...) are stripped too; they are restored from
     * the linked model by the repair pass like every other option.
     */
    private static void writeStructuralSources(ProtoSourceSet sources, Path dir)
            throws ProtoCompilationException {
        boolean needsFieldMask = !sources.contains(FIELD_MASK_PATH);
        try {
            for (ProtoSource source : sources.sources()) {
                Path target = dir.resolve(source.path()).normalize();
                if (!target.startsWith(dir)) {
                    throw new ProtoCompilationException("Unsafe source path: " + source.path()
                            + " (origin: " + source.origin() + ")");
                }
                Files.createDirectories(target.getParent());
                Files.writeString(target, OptionStrippingRewriter.strip(source.path(), source.content()));
            }
            if (needsFieldMask) {
                Path fieldMask = dir.resolve(FIELD_MASK_PATH);
                Files.createDirectories(fieldMask.getParent());
                Files.writeString(fieldMask, FIELD_MASK_PROTO);
            }
        } catch (IOException e) {
            throw new ProtoCompilationException("Failed to stage sources for compilation", e);
        }
    }

    private static void writeSources(ProtoSourceSet sources, Path dir) throws ProtoCompilationException {
        boolean needsFieldMask = !sources.contains(FIELD_MASK_PATH);
        try {
            for (ProtoSource source : sources.sources()) {
                Path target = dir.resolve(source.path()).normalize();
                if (!target.startsWith(dir)) {
                    throw new ProtoCompilationException("Unsafe source path: " + source.path()
                            + " (origin: " + source.origin() + ")");
                }
                Files.createDirectories(target.getParent());
                Files.writeString(target, source.content());
            }
            if (needsFieldMask) {
                Path fieldMask = dir.resolve(FIELD_MASK_PATH);
                Files.createDirectories(fieldMask.getParent());
                Files.writeString(fieldMask, FIELD_MASK_PROTO);
            }
        } catch (IOException e) {
            throw new ProtoCompilationException("Failed to stage sources for compilation", e);
        }
    }

    private static Schema link(FileSystem fileSystem, Path dir) throws ProtoCompilationException {
        try {
            SchemaLoader loader = new SchemaLoader(fileSystem);
            loader.setLoadExhaustively(true);
            loader.initRoots(List.of(Location.get(dir.toString())), List.of());
            return loader.loadSchema();
        } catch (Exception e) {
            throw new ProtoCompilationException("Failed to link proto sources: " + e.getMessage(), e);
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
     * Writes every element's options, and what else the encoder leaves out, from Wire's linked
     * model into the option-free structural set and returns the completed set.
     *
     * <p>The structural encode carries no options at all (see
     * {@link OptionStrippingRewriter}), so this pass is the single source of every option
     * payload in the compiled set: standard options ({@code java_package},
     * {@code deprecated}, ...) and custom extensions alike. The linked {@code Options} maps are
     * keyed by {@code ProtoMember} and fully intact; {@link LinkedOptionsRepair} walks the
     * model and the encoded tree in parallel and sets each non-empty options payload with bytes
     * re-encoded by {@link LinkedOptionsEncoder}. Extension descriptors resolve against
     * {@link FileDescriptor}s built from the encoded structure, which is already correct.</p>
     */
    private static FileDescriptorSet complete(
            ProtoSourceSet sources, Schema schema, Schema structure, Map<String, FileDescriptorProto> protos)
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
            String path = entry.getKey();
            FileDescriptorProto file = entry.getValue();
            ProtoFile protoFile = schema.protoFile(path);
            if (protoFile != null) {
                // An import that Wire supplies stays as Wire encodes it.
                ProtoSource source = sources.get(path).orElse(null);
                if (source != null) {
                    file = EncodedFileCompletion.complete(
                            protoFile.toElement(), structure.protoFile(path).toElement(), source.content(), file);
                }
                file = LinkedOptionsRepair.repair(protoFile, file, optionsEncoder);
            }
            repaired.put(path, file);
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
