package ai.protomolt.proto.registry;

import ai.protomolt.proto.meta.DescriptorMetadata;
import ai.protomolt.proto.meta.DocumentationCoverage;
import ai.protomolt.proto.meta.DocumentationProto;
import ai.protomolt.proto.meta.FileMeta;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;

import java.util.Set;

/**
 * Documentation evidence captured when a version enters this registry.
 * Only direct references from other subjects' latest versions count toward reuse.
 *
 * @param documented declarations with nonblank descriptions
 * @param eligible declared messages, fields and enum values in the entry file
 * @param owner whether the owner is nonblank
 * @param license whether the license is nonblank
 * @param versionNotes whether the version notes are nonblank
 * @param reusedBy distinct dependent subjects at registration
 */
public record DocumentationScore(int documented, int eligible, boolean owner,
                                 boolean license, boolean versionNotes, int reusedBy) {

    public DocumentationScore {
        if (documented < 0 || documented > eligible || reusedBy < 0) {
            throw new IllegalArgumentException("Invalid documentation or reuse counts");
        }
    }

    static DocumentationScore measure(
            SchemaVersionView store, String subject, FileDescriptor file, DescriptorUniverse universe) {
        var visible = universe.extensionFilesOf(file);
        var coverage = DocumentationCoverage.measure(file, option -> declares(universe, visible, option));
        var metadata = declares(universe, visible, DocumentationProto.file.getDescriptor())
                ? DescriptorMetadata.file(file).orElse(FileMeta.getDefaultInstance())
                : FileMeta.getDefaultInstance();
        int dependents = 0;
        for (String other : store.subjects()) {
            if (subject.equals(other)) {
                continue;
            }
            var latest = store.latest(other);
            if (latest.isPresent() && latest.get().references().stream()
                    .anyMatch(reference -> subject.equals(reference.subject()))) {
                dependents++;
            }
        }
        return new DocumentationScore(coverage.documented(), coverage.total(),
                !metadata.getOwner().isBlank(), !metadata.getLicense().isBlank(),
                !metadata.getVersionNotes().isBlank(), dependents);
    }

    // Unknown option bytes carry only a number. Check its meaning in the submitted schema first.
    private static boolean declares(DescriptorUniverse universe, Set<String> visible, FieldDescriptor option) {
        var extension = universe.extensions().findImmutableExtensionByName(option.getFullName());
        if (extension == null) {
            return false;
        }
        var field = extension.descriptor;
        return visible.contains(field.getFile().getName()) && field.getNumber() == option.getNumber()
                && field.getContainingType().getFullName().equals(option.getContainingType().getFullName())
                && !field.isRepeated() && field.getType() == option.getType()
                && matchesMetadata(field.getMessageType(), option.getMessageType());
    }

    // The four generated metadata types contain strings and string maps. Check the map entry
    // fields too, since decoding the option reads the whole payload even for a single description.
    private static boolean matchesMetadata(Descriptor actual, Descriptor expected) {
        if (!actual.getFullName().equals(expected.getFullName())) {
            return false;
        }
        for (var member : expected.getFields()) {
            var candidate = actual.findFieldByNumber(member.getNumber());
            if (candidate == null || !candidate.getName().equals(member.getName())
                    || candidate.getType() != member.getType()
                    || candidate.isRepeated() != member.isRepeated()
                    || candidate.isRequired() != member.isRequired()
                    || candidate.getContainingOneof() != null
                    || candidate.isMapField() != member.isMapField()) {
                return false;
            }
            if (member.isMapField() && !matchesMetadata(candidate.getMessageType(), member.getMessageType())) {
                return false;
            }
        }
        return true;
    }

    /** Up to 60 points for descriptions, rounded down. */
    public int coveragePoints() {
        return eligible == 0 ? 0 : (int) (60L * documented / eligible);
    }

    /** Ten points per populated file option. */
    public int metadataPoints() {
        return (owner ? 10 : 0) + (license ? 10 : 0) + (versionNotes ? 10 : 0);
    }

    /** Ten points when another subject references this one. */
    public int reusePoints() {
        return reusedBy > 0 ? 10 : 0;
    }

    /** Score out of 100 at registration. */
    public int total() {
        return coveragePoints() + metadataPoints() + reusePoints();
    }
}
