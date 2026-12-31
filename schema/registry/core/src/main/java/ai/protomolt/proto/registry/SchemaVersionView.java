package ai.protomolt.proto.registry;

import java.util.List;
import java.util.Optional;

/** Target registry versions visible to a registration, including staged dependencies. */
public interface SchemaVersionView {

    /** All subjects holding at least one version, sorted lexicographically. */
    List<String> subjects();

    /** The given version of the subject, when both exist. */
    Optional<StoredSchema> version(String subject, int version);

    /** The subject's highest version, when the subject exists. */
    Optional<StoredSchema> latest(String subject);
}
