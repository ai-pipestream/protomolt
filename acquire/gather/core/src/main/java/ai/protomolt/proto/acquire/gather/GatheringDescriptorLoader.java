package ai.protomolt.proto.acquire.gather;

import ai.protomolt.proto.descriptors.DescriptorLoader;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ImportMap;
import ai.protomolt.proto.sources.ProtoCompilationException;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;

import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A {@link DescriptorLoader} backed by a {@link ProtoGatherer}: sources are gathered and
 * compiled lazily on first use, and the compiled result is cached until {@link #refresh()}.
 *
 * <p>This is the bridge between the gathering layer and the descriptor SPI — wire it into a
 * {@code DescriptorRegistry} via {@code addLoader} and gathered types resolve on demand.
 * {@link #loadDescriptors()} returns descriptors for the gathered files only, not the
 * {@code google/protobuf/*} imports the compiler supplies. Instances are thread-safe.</p>
 */
public final class GatheringDescriptorLoader implements DescriptorLoader, AutoCloseable {

    private final ProtoGatherer gatherer;
    private final ProtoSourceCompiler compiler;
    private final ReentrantLock compileLock = new ReentrantLock();

    private volatile Compiled cached;

    private record Compiled(ProtoSourceSet sources, CompiledProtos compiled) {
    }

    /** Wraps the gatherer with a fresh {@link ProtoSourceCompiler}. */
    public GatheringDescriptorLoader(ProtoGatherer gatherer) {
        this(gatherer, new ProtoSourceCompiler());
    }

    public GatheringDescriptorLoader(ProtoGatherer gatherer, ProtoSourceCompiler compiler) {
        this.gatherer = Objects.requireNonNull(gatherer, "gatherer");
        this.compiler = Objects.requireNonNull(compiler, "compiler");
    }

    /**
     * Wraps {@code gatherer} and {@code importMap} using an explicit {@link ProtoSourceCompiler}.
     */
    public GatheringDescriptorLoader(
            ProtoGatherer gatherer,
            ProtoSourceCompiler compiler,
            ImportMap importMap) {
        this(
                ImportMapProtoGatherer.of(
                        Objects.requireNonNull(gatherer, "gatherer"),
                        Objects.requireNonNull(importMap, "importMap")),
                compiler);
    }

    /** Creates an offline descriptor loader resolving all mapped schemas in {@code importMap}. */
    public static GatheringDescriptorLoader fromImportMap(ImportMap importMap) {
        return new GatheringDescriptorLoader(
                ImportMapProtoGatherer.of(Objects.requireNonNull(importMap, "importMap")));
    }

    /**
     * Wraps {@code gatherer} so its transitive {@code .proto} and IRI imports resolve offline
     * through {@code importMap} with SHA-256 verification.
     */
    public static GatheringDescriptorLoader withImportMap(
            ProtoGatherer gatherer,
            ImportMap importMap) {
        return new GatheringDescriptorLoader(
                ImportMapProtoGatherer.of(
                        Objects.requireNonNull(gatherer, "gatherer"),
                        Objects.requireNonNull(importMap, "importMap")));
    }

    /**
     * Wraps {@code gatherer} with offline {@code importMap} resolution and a lazy {@code fallback}
     * gatherer consulted only when unmapped imports remain unresolved.
     */
    public static GatheringDescriptorLoader withImportMap(
            ProtoGatherer gatherer,
            ImportMap importMap,
            ProtoGatherer fallback) {
        return new GatheringDescriptorLoader(
                ImportMapProtoGatherer.builder()
                        .source(Objects.requireNonNull(gatherer, "gatherer"))
                        .importMap(Objects.requireNonNull(importMap, "importMap"))
                        .fallback(Objects.requireNonNull(fallback, "fallback"))
                        .build());
    }

    private Compiled compiled() throws DescriptorLoadException {
        Compiled current = cached;
        if (current != null) {
            return current;
        }
        compileLock.lock();
        try {
            if (cached == null) {
                try {
                    ProtoSourceSet sources = gatherer.gather();
                    cached = new Compiled(sources, compiler.compile(sources));
                } catch (GatherException e) {
                    throw new DescriptorLoadException(
                            "Failed to gather protos from " + gatherer.origin(), e);
                } catch (ProtoCompilationException e) {
                    throw new DescriptorLoadException(
                            "Failed to compile protos gathered from " + gatherer.origin(), e);
                }
            }
            return cached;
        } finally {
            compileLock.unlock();
        }
    }

    /** Returns the encoded {@link FileDescriptorSet} produced by compiling the gathered sources. */
    public FileDescriptorSet loadDescriptorSet() throws DescriptorLoadException {
        return compiled().compiled().descriptorSet();
    }

    /** Descriptors for the gathered files, in gathering order (no compiler-supplied extras). */
    @Override
    public List<FileDescriptor> loadDescriptors() throws DescriptorLoadException {
        Compiled state = compiled();
        List<FileDescriptor> descriptors = new ArrayList<>(state.sources().size());
        for (String path : state.sources().paths()) {
            state.compiled().descriptorFor(path).ifPresent(descriptors::add);
        }
        return descriptors;
    }

    /** Looks up a compiled file by import path, e.g. {@code common/v1/a.proto}. */
    @Override
    public FileDescriptor loadDescriptor(String fileName) throws DescriptorLoadException {
        return compiled().compiled().descriptorFor(fileName).orElse(null);
    }

    /**
     * Finds the gathered file defining the given message type: first by fully qualified name,
     * then by simple name, nested types included.
     */
    @Override
    public FileDescriptor loadDescriptorForType(String fullTypeName) throws DescriptorLoadException {
        List<FileDescriptor> descriptors = loadDescriptors();
        for (FileDescriptor descriptor : descriptors) {
            if (containsMessage(descriptor.getMessageTypes(), fullTypeName, true)) {
                return descriptor;
            }
        }
        for (FileDescriptor descriptor : descriptors) {
            if (containsMessage(descriptor.getMessageTypes(), fullTypeName, false)) {
                return descriptor;
            }
        }
        return null;
    }

    private static boolean containsMessage(List<Descriptor> messages, String name, boolean fullyQualified) {
        for (Descriptor message : messages) {
            String candidate = fullyQualified ? message.getFullName() : message.getName();
            if (candidate.equals(name)
                    || containsMessage(message.getNestedTypes(), name, fullyQualified)) {
                return true;
            }
        }
        return false;
    }

    /** Drops the cached compilation; the next load gathers and compiles again. */
    public void refresh() {
        compileLock.lock();
        try {
            cached = null;
        } finally {
            compileLock.unlock();
        }
    }

    @Override
    public void close() {
        refresh();
    }

    @Override
    public boolean isAvailable() {
        return gatherer.isAvailable();
    }

    @Override
    public String getLoaderType() {
        return "Proto Gatherer (" + gatherer.origin() + ")";
    }
}
