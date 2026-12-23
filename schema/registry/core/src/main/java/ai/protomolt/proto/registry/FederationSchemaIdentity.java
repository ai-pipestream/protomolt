package ai.protomolt.proto.registry;

import ai.protomolt.proto.registry.FederationPeer.FederatedReference;
import ai.protomolt.proto.registry.FederationPeer.FederatedVersion;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoCompilationException;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.FileDescriptor;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;

/**
 * Package-private canonical protobuf schema compilation, equivalence comparison, and binary-to-text
 * multi-file decomposition for {@link SelectiveRegistryFederation}.
 */
final class FederationSchemaIdentity {

    private static final String WELL_KNOWN_PREFIX = "google/protobuf/";
    private static final String NEUTRAL_ROOT = "__root__.proto";
    private static final ProtoSourceCompiler COMPILER = new ProtoSourceCompiler();

    /**
     * One {@link FederatedVersion} compiled with everything it imports.
     *
     * @param closureSet compiled {@link FileDescriptorSet} (stripped of source positions)
     * @param rootPath   path of the version's own file in {@code closureSet}
     * @param schema     what the version says, whatever its texts look like
     * @param texts      the texts it was compiled from, or null for a binary version
     */
    record CompiledIdentity(
            FileDescriptorSet closureSet, String rootPath, Schema schema, SourceTexts texts) {
    }

    /**
     * The files of a closure: its root under a neutral name, and each import in full. The options,
     * default values and extensions of an import count too, because the version above it is what
     * leads a reader to one version of the import or to the other.
     */
    record Schema(FileDescriptorProto root, Map<String, FileDescriptorProto> imports) {

        static Schema of(FileDescriptorSet closureSet, String rootPath) {
            FileDescriptorProto root = null;
            Map<String, FileDescriptorProto> imports = HashMap.newHashMap(closureSet.getFileCount());
            for (FileDescriptorProto file : closureSet.getFileList()) {
                if (file.getName().equals(rootPath)) {
                    root = file.toBuilder().setName(NEUTRAL_ROOT).build();
                } else {
                    imports.put(file.getName(), file);
                }
            }
            if (root == null) {
                throw new IllegalStateException("compiled closure lacks its root " + rootPath);
            }
            return new Schema(root, imports);
        }
    }

    /** The text of a version and, by import path, of everything it imports. */
    record SourceTexts(String root, Map<String, String> imports) {
    }

    /**
     * Decomposed text-plus-references representation of a binary multi-file {@link FederatedVersion}
     * for targets that accept only {@code .proto} source text and explicit references.
     *
     * @param dependencyVersions dependency files in topological order (excluding {@code rootVersion})
     * @param rootVersion        rewritten root version carrying explicit {@link FederatedReference}s
     */
    record DecomposedBinary(
            List<FederatedVersion> dependencyVersions,
            FederatedVersion rootVersion) {
    }

    private FederationSchemaIdentity() {
    }

    static CompiledIdentity compile(
            FederatedVersion version,
            BiFunction<String, String, Optional<FederatedVersion>> resolver) {
        if (version.binaryArtifact() != null) {
            return compileBinary(version);
        }
        Map<String, String> files = new LinkedHashMap<>();
        collectReferences(version.references(), resolver, files, new LinkedHashSet<>());
        String rootPath = synthesizeRootFileName(version.subject(), files);
        ProtoSourceSet.Builder builder = ProtoSourceSet.builder();
        for (Map.Entry<String, String> entry : files.entrySet()) {
            builder.add(entry.getKey(), entry.getValue(), "federation:" + version.subject());
        }
        builder.add(rootPath, version.schemaText(), "federation:" + version.subject());
        CompiledProtos compiled;
        try {
            compiled = COMPILER.compile(builder.build());
        } catch (ProtoCompilationException e) {
            throw new InvalidSchemaException(version.subject(), e.getMessage(), e);
        }
        FileDescriptorSet stripped = stripSourceLocations(compiled.descriptorSet(), rootPath);
        return new CompiledIdentity(stripped, rootPath, Schema.of(stripped, rootPath),
                new SourceTexts(version.schemaText(), files));
    }

    static DecomposedBinary decomposeForTextTarget(FederatedVersion binaryVersion) {
        DescriptorRegistrationResult.Artifact artifact = binaryVersion.binaryArtifact();
        BinaryDescriptorValidator.ValidatedDescriptorSet validated =
                BinaryDescriptorValidator.validate(
                        binaryVersion.subject(), artifact.descriptorSet(), artifact.entryFile());
        Map<String, FileDescriptor> linked = validated.linkedFiles();
        String entryFile = artifact.entryFile();

        // Label each file after its imports, so a file's label covers its own
        // text and the labels it directly references. A change anywhere below
        // a file changes that file's label, even when its text is unchanged.
        List<FederatedVersion> deps = new ArrayList<>();
        Map<String, String> depLabels = new LinkedHashMap<>();
        labelDependenciesFirst(
                entryFile, linked, validated, depLabels, deps, new HashSet<>(), binaryVersion);

        FileDescriptor rootFd = linked.get(entryFile);
        List<FederatedReference> rootRefs = directNonWktReferences(
                rootFd, depLabels, binaryVersion.versionLabel());
        String rootText = validated.entrySchemaText();
        FederatedVersion rewrittenRoot = new FederatedVersion(
                binaryVersion.subject(),
                binaryVersion.versionLabel(),
                rootText,
                rootRefs,
                null);
        return new DecomposedBinary(List.copyOf(deps), rewrittenRoot);
    }

    private static void labelDependenciesFirst(
            String path,
            Map<String, FileDescriptor> linked,
            BinaryDescriptorValidator.ValidatedDescriptorSet validated,
            Map<String, String> labels,
            List<FederatedVersion> deps,
            Set<String> visiting,
            FederatedVersion binaryVersion) {
        boolean entry = path.equals(binaryVersion.binaryArtifact().entryFile());
        // An entry file may carry a well-known name and still import files of its own.
        if ((!entry && isBundledWellKnown(path)) || labels.containsKey(path)) {
            return;
        }
        FileDescriptor fd = linked.get(path);
        if (fd == null) {
            throw new InvalidSchemaException(
                    binaryVersion.subject(), "import '" + path + "' is missing from the closure");
        }
        if (!visiting.add(path)) {
            throw new InvalidSchemaException(
                    binaryVersion.subject(), "cyclic import at '" + path + "'");
        }
        try {
            for (String dependency : BinaryDescriptorValidator.importsOf(fd.toProto())) {
                labelDependenciesFirst(
                        dependency, linked, validated, labels, deps, visiting, binaryVersion);
            }
        } finally {
            visiting.remove(path);
        }
        if (entry) {
            return;
        }
        String text = validated.renderedFiles().get(path);
        StringBuilder framed = new StringBuilder();
        frame(framed, text);
        for (String dependency : BinaryDescriptorValidator.importsOf(fd.toProto())) {
            if (!isBundledWellKnown(dependency)) {
                frame(framed, dependency);
                frame(framed, labels.get(dependency));
            }
        }
        String label = "sha256:" + DescriptorSetArtifacts.sha256(
                ByteString.copyFromUtf8(framed.toString())).substring(0, 16);
        labels.put(path, label);
        deps.add(new FederatedVersion(
                path,
                label,
                text,
                directNonWktReferences(fd, labels, binaryVersion.versionLabel()),
                null));
    }

    private static void frame(StringBuilder out, String value) {
        out.append(value.length()).append(':').append(value);
    }

    private static CompiledIdentity compileBinary(FederatedVersion version) {
        DescriptorRegistrationResult.Artifact artifact = version.binaryArtifact();
        BinaryDescriptorValidator.ValidatedDescriptorSet validated =
                BinaryDescriptorValidator.validate(
                        version.subject(), artifact.descriptorSet(), artifact.entryFile());
        FileDescriptorSet.Builder nonWkt = FileDescriptorSet.newBuilder();
        for (FileDescriptor fd : validated.linkedFiles().values()) {
            if (!isBundledWellKnown(fd.getName()) || fd.getName().equals(artifact.entryFile())) {
                nonWkt.addFile(fd.toProto().toBuilder().clearSourceCodeInfo().build());
            }
        }
        FileDescriptorSet closureSet = nonWkt.build();
        return new CompiledIdentity(closureSet, artifact.entryFile(),
                Schema.of(closureSet, artifact.entryFile()), null);
    }

    private static List<FederatedReference> directNonWktReferences(
            FileDescriptor fd,
            Map<String, String> depLabels,
            String fallbackVersionLabel) {
        List<FederatedReference> refs = new ArrayList<>();
        for (String dep : BinaryDescriptorValidator.importsOf(fd.toProto())) {
            if (!isBundledWellKnown(dep)) {
                String label = depLabels.getOrDefault(dep, fallbackVersionLabel);
                refs.add(new FederatedReference(dep, dep, label));
            }
        }
        return List.copyOf(refs);
    }

    private static boolean isBundledWellKnown(String path) {
        return path.startsWith(WELL_KNOWN_PREFIX)
                && BinaryDescriptorValidator.wellKnownDescriptor(path) != null;
    }

    private static void collectReferences(
            List<FederatedReference> references,
            BiFunction<String, String, Optional<FederatedVersion>> resolver,
            Map<String, String> files,
            Set<String> inProgress) {
        for (FederatedReference ref : references) {
            String coord = ref.subject() + "@" + ref.versionLabel();
            if (inProgress.contains(coord)) {
                throw new InvalidSchemaException(
                        ref.subject(), "cyclic schema reference at " + coord);
            }
            FederatedVersion target = resolver.apply(ref.subject(), ref.versionLabel())
                    .orElseThrow(() -> new InvalidSchemaException(
                            ref.subject(),
                            "unresolved federated reference " + ref.name() + " -> " + coord));
            String existing = files.get(ref.name());
            if (existing != null) {
                if (!existing.equals(target.schemaText())) {
                    throw new InvalidSchemaException(
                            ref.subject(),
                            "conflicting content for import path '" + ref.name() + "'");
                }
                continue;
            }
            inProgress.add(coord);
            try {
                collectReferences(target.references(), resolver, files, inProgress);
            } finally {
                inProgress.remove(coord);
            }
            files.put(ref.name(), target.schemaText());
        }
    }

    private static FileDescriptorSet stripSourceLocations(FileDescriptorSet raw, String rootPath) {
        FileDescriptorSet.Builder out = FileDescriptorSet.newBuilder();
        for (FileDescriptorProto file : raw.getFileList()) {
            if (!isBundledWellKnown(file.getName()) || file.getName().equals(rootPath)) {
                out.addFile(file.toBuilder().clearSourceCodeInfo().build());
            }
        }
        return out.build();
    }

    private static String synthesizeRootFileName(String subject, Map<String, String> files) {
        StringBuilder clean = new StringBuilder(subject.length());
        subject.codePoints().forEach(cp -> {
            if ((cp >= 'A' && cp <= 'Z')
                    || (cp >= 'a' && cp <= 'z')
                    || (cp >= '0' && cp <= '9')
                    || cp == '.'
                    || cp == '_'
                    || cp == '-'
                    || cp == '/') {
                clean.appendCodePoint(cp);
            } else {
                clean.append('_');
            }
        });
        String name = clean.toString();
        while (name.startsWith("/")) {
            name = name.substring(1);
        }
        if (name.isBlank() || name.contains("..") || name.endsWith("/")) {
            name = "root.proto";
        }
        if (!name.endsWith(".proto")) {
            name += ".proto";
        }
        while (files.containsKey(name)) {
            name = "_" + name;
        }
        return name;
    }
}
