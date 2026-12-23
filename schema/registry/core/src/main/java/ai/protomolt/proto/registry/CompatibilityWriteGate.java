package ai.protomolt.proto.registry;

import ai.protomolt.proto.compat.CompatibilityChecker;
import ai.protomolt.proto.compat.CompatibilityException;
import ai.protomolt.proto.compat.CompatibilityMode;
import ai.protomolt.proto.compat.CompatibilityResult;
import ai.protomolt.proto.compat.SchemaChange;
import ai.protomolt.proto.sources.ProtoCompilationException;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.InvalidProtocolBufferException;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * A {@link SchemaRegistryStore.WriteGate} backed by {@code protomolt-compat}: registrations are
 * checked against the subject's history under its effective compatibility mode, and violations
 * reject the write with the rule, path and reason.
 *
 * <p>Non-transitive modes check the candidate against the latest version only; the
 * {@code *_TRANSITIVE} modes check every version in the history. Candidate and historical
 * schemas are resolved with their transitive references from the store, so cross-subject
 * imports participate in the comparison. Wire rules always apply; JSON and source rule layers
 * follow the flags given at construction (see
 * {@link ai.protomolt.proto.compat.CompatibilityChecker.Builder}).</p>
 *
 * <p>A candidate that fails to resolve or compile is reported as a violation rather than an
 * error; the store's own compile verification then produces the typed failure.</p>
 */
public final class CompatibilityWriteGate implements SchemaRegistryStore.WriteGate {

    private static final ProtoSourceCompiler COMPILER = new ProtoSourceCompiler();

    private final CompatibilityChecker checker;

    /** A gate enforcing wire rules only, matching Confluent's protobuf checking. */
    public CompatibilityWriteGate() {
        this(CompatibilityChecker.create());
    }

    /** A gate using the given checker (e.g. with JSON or source rules enabled). */
    public CompatibilityWriteGate(CompatibilityChecker checker) {
        this.checker = checker;
    }

    @Override
    public List<String> validate(String subject, String mode, List<StoredSchema> history,
                                 String schemaText, List<SchemaReference> references,
                                 SchemaRegistryStore store) {
        if (history.isEmpty()) {
            return List.of();
        }
        CompatibilityMode compatMode = CompatibilityMode.valueOf(mode);
        List<StoredSchema> against = switch (compatMode) {
            case BACKWARD_TRANSITIVE, FORWARD_TRANSITIVE, FULL_TRANSITIVE -> history;
            default -> List.of(history.getLast());
        };
        StoredSchemaSources.Resolved candidate;
        try {
            candidate = StoredSchemaSources.resolve(store, subject, schemaText, references);
        } catch (RegistryStoreException e) {
            return List.of("candidate does not resolve: " + e.getMessage());
        }
        List<String> violations = new ArrayList<>();
        for (StoredSchema previous : against) {
            try {
                Optional<ByteString> binary =
                        store.versionDescriptorSet(previous.subject(), previous.version());
                CompatibilityResult result;
                if (binary.isPresent()) {
                    FileDescriptorSet candidateSet =
                            COMPILER.compile(candidate.sources()).descriptorSet();
                    result = checker.check(
                            descriptorSetOf(store, previous), candidateSet, compatMode);
                } else {
                    StoredSchemaSources.Resolved old = StoredSchemaSources.resolve(store, previous);
                    result = checker.check(old.sources(), candidate.sources(), compatMode);
                }
                for (SchemaChange change : result.violations()) {
                    violations.add("v" + previous.version() + ": " + change.ruleId()
                            + " at " + change.path() + ": " + change.message());
                }
            } catch (CompatibilityException
                    | RegistryStoreException
                    | ProtoCompilationException
                    | InvalidProtocolBufferException e) {
                violations.add("v" + previous.version() + ": comparison failed: " + e.getMessage());
            }
        }
        return List.copyOf(violations);
    }

    /**
     * Validates a binary {@link FileDescriptorSet} candidate directly against the subject's
     * historical descriptor sets without dropping binary descriptor metadata.
     *
     * @param mode         effective compatibility mode (never {@code NONE})
     * @param history      ascending subject version history
     * @param candidateSet validated candidate {@link FileDescriptorSet}
     * @param store        store supplying historical schemas and preserved binary artifacts
     * @return immutable list of violations (empty when compatible)
     */
    public List<String> validateDescriptorSet(
            String mode,
            List<StoredSchema> history,
            FileDescriptorSet candidateSet,
            SchemaRegistryStore store) {
        if (history.isEmpty()) {
            return List.of();
        }
        return checkAgainstHistory(mode, history, candidateSet, store);
    }

    private List<String> checkAgainstHistory(
            String mode,
            List<StoredSchema> history,
            FileDescriptorSet candidateSet,
            SchemaRegistryStore store) {
        CompatibilityMode compatMode = CompatibilityMode.valueOf(mode);
        List<StoredSchema> against = switch (compatMode) {
            case BACKWARD_TRANSITIVE, FORWARD_TRANSITIVE, FULL_TRANSITIVE -> history;
            default -> List.of(history.getLast());
        };
        List<String> violations = new ArrayList<>();
        for (StoredSchema previous : against) {
            try {
                FileDescriptorSet oldSet = descriptorSetOf(store, previous);
                CompatibilityResult result = checker.check(oldSet, candidateSet, compatMode);
                for (SchemaChange change : result.violations()) {
                    violations.add("v" + previous.version() + ": " + change.ruleId()
                            + " at " + change.path() + ": " + change.message());
                }
            } catch (RegistryStoreException
                    | ProtoCompilationException
                    | InvalidProtocolBufferException e) {
                violations.add("v" + previous.version() + ": comparison failed: " + e.getMessage());
            }
        }
        return List.copyOf(violations);
    }

    private static FileDescriptorSet descriptorSetOf(SchemaRegistryStore store, StoredSchema schema)
            throws RegistryStoreException, ProtoCompilationException, InvalidProtocolBufferException {
        Optional<DescriptorRegistrationResult.Artifact> binary =
                store.versionDescriptorArtifact(schema.subject(), schema.version());
        if (binary.isPresent()) {
            DescriptorRegistrationResult.Artifact artifact = binary.get();
            return BinaryDescriptorValidator.validate(
                    schema.subject(), artifact.descriptorSet(), artifact.entryFile()).parsedSet();
        }
        StoredSchemaSources.Resolved resolved = StoredSchemaSources.resolve(store, schema);
        return COMPILER.compile(resolved.sources()).descriptorSet();
    }
}
