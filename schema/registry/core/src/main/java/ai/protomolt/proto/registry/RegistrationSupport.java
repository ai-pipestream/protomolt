package ai.protomolt.proto.registry;

import ai.protomolt.proto.registry.SchemaRegistryStore.WriteGate;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoCompilationException;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import com.google.protobuf.Descriptors.FileDescriptor;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;

/**
 * The registration pipeline shared by every {@link SchemaRegistryStore} implementation:
 * reference verification, write-gate enforcement and compile verification. Callers invoke the
 * steps under their own write lock, in the documented order.
 */
public final class RegistrationSupport {

    private static final ProtoSourceCompiler COMPILER = new ProtoSourceCompiler();

    private RegistrationSupport() {
    }

    /**
     * Validates a subject name.
     *
     * <p>{@code "."} and {@code ".."} are rejected because a file-backed store derives a
     * directory name from the subject. {@link java.net.URLEncoder} leaves dots unencoded — it
     * treats them as unreserved — so those two names survive encoding as relative path segments
     * and resolve outside the intended subject directory. Encoding cannot be tightened without
     * changing the on-disk name of every legitimate dotted subject, so the names are refused at
     * the boundary instead. Stores that never touch the filesystem apply the same rule so both
     * implementations accept the same inputs.
     */
    public static String requireSubject(String subject) {
        Objects.requireNonNull(subject, "subject");
        if (subject.isBlank()) {
            throw new IllegalArgumentException("subject must not be blank");
        }
        if (subject.equals(".") || subject.equals("..")) {
            throw new IllegalArgumentException(
                    "subject must not be '.' or '..'; got '" + subject + "'");
        }
        return subject;
    }

    /** Every reference must already exist in the store. */
    public static void verifyReferences(SchemaRegistryStore store, List<SchemaReference> references)
            throws ReferenceNotFoundException {
        for (SchemaReference reference : references) {
            if (store.version(reference.subject(), reference.version()).isEmpty()) {
                throw new ReferenceNotFoundException(reference);
            }
        }
    }

    /** The subject's full history, ascending by version. */
    public static List<StoredSchema> history(SchemaRegistryStore store, String subject) {
        List<StoredSchema> history = new ArrayList<>();
        for (int version : store.versions(subject)) {
            history.add(store.version(subject, version).orElseThrow(() ->
                    new RegistryStoreException("Missing listed schema version " + version
                            + " for subject " + subject)));
        }
        return List.copyOf(history);
    }

    /**
     * Runs the write gate with the subject's effective mode, unless the gate is absent or the
     * mode is {@code NONE}.
     *
     * @throws IncompatibleRegistrationException carrying the gate's violations
     */
    public static void enforceWriteGate(WriteGate gate, SchemaRegistryStore store, String subject,
                                 List<StoredSchema> history, String schemaText,
                                 List<SchemaReference> references)
            throws IncompatibleRegistrationException {
        if (gate == null) {
            return;
        }
        String mode = store.compatibilityMode(subject).orElseGet(store::globalCompatibilityMode);
        if (CompatibilityModes.NONE.equals(mode)) {
            return;
        }
        List<String> violations = gate.validate(subject, mode, history, schemaText, references, store);
        if (!violations.isEmpty()) {
            throw new IncompatibleRegistrationException(subject, violations);
        }
    }

    /**
     * Runs the write gate for a binary {@code FileDescriptorSet} registration under the subject's
     * effective compatibility mode, using direct descriptor-set comparison when backed by
     * {@link CompatibilityWriteGate} and delegating to {@link WriteGate#validate} for custom gates.
     *
     * @param gate      configured write gate, or {@code null}
     * @param store     read view of the store
     * @param subject   target subject name
     * @param history   existing ascending subject history
     * @param candidate validated binary descriptor set
     * @throws IncompatibleRegistrationException carrying the gate's violations
     */
    public static void enforceDescriptorWriteGate(
            WriteGate gate,
            SchemaRegistryStore store,
            String subject,
            List<StoredSchema> history,
            BinaryDescriptorValidator.ValidatedDescriptorSet candidate)
            throws IncompatibleRegistrationException {
        if (gate == null) {
            return;
        }
        String mode = store.compatibilityMode(subject).orElseGet(store::globalCompatibilityMode);
        if (CompatibilityModes.NONE.equals(mode)) {
            return;
        }
        List<String> violations;
        if (gate instanceof CompatibilityWriteGate compatGate) {
            violations = compatGate.validateDescriptorSet(
                    mode, history, candidate.parsedSet(), store);
        } else {
            violations = gate.validate(
                    subject, mode, history, candidate.entrySchemaText(), List.of(), store);
        }
        if (!violations.isEmpty()) {
            throw new IncompatibleRegistrationException(subject, violations);
        }
    }

    /**
     * Compiles the candidate together with its resolved transitive reference texts, rejecting
     * syntactically invalid or unlinkable schemas.
     *
     * @throws InvalidSchemaException carrying the compiler's message
     */
    public static void compileCandidate(SchemaRegistryStore store, String subject, String schemaText,
                                        List<SchemaReference> references)
            throws InvalidSchemaException, ReferenceNotFoundException {
        compile(subject, StoredSchemaSources.resolve(store, subject, schemaText, references));
    }

    /** Compiles a text registration and measures the entry file from the same compilation. */
    public static DocumentationScore scoreText(
            SchemaVersionView store, String subject, String schemaText, List<SchemaReference> references)
            throws InvalidSchemaException, ReferenceNotFoundException {
        var resolved = StoredSchemaSources.resolveText(store, subject, schemaText, references);
        var compiled = compile(subject, resolved);
        var file = compiled.descriptorFor(resolved.rootPath()).orElseThrow(() ->
                new InvalidSchemaException(subject, "Missing compiled entry " + resolved.rootPath()));
        return score(store, subject, file, compiled.fileDescriptors());
    }

    private static CompiledProtos compile(String subject, StoredSchemaSources.Resolved resolved) {
        try {
            return COMPILER.compile(resolved.sources());
        } catch (ProtoCompilationException e) {
            throw new InvalidSchemaException(subject, e.getMessage(), e);
        }
    }

    /** Measures a binary entry directly from the validated descriptor graph. */
    public static DocumentationScore scoreBinary(
            SchemaVersionView store, String subject, BinaryDescriptorValidator.ValidatedDescriptorSet candidate) {
        String entry = candidate.artifact().entryFile();
        var file = candidate.linkedFiles().get(entry);
        if (file == null) {
            throw new InvalidSchemaException(subject, "Missing linked entry " + entry);
        }
        return score(store, subject, file, candidate.linkedFiles().values());
    }

    private static DocumentationScore score(
            SchemaVersionView store, String subject, FileDescriptor file, Collection<FileDescriptor> linked) {
        try {
            return DocumentationScore.measure(store, subject, file, new DescriptorUniverse(linked));
        } catch (IllegalArgumentException e) {
            throw new InvalidSchemaException(subject, "Invalid documentation metadata", e);
        }
    }
}
