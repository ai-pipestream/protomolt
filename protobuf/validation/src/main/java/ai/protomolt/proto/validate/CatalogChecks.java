package ai.protomolt.proto.validate;

import ai.protomolt.proto.formats.Formats;
import ai.protomolt.proto.formats.PostalMasks;
import ai.protomolt.proto.validate.model.FieldConstraints;
import ai.protomolt.proto.validate.model.RepeatedConstraints;
import ai.protomolt.proto.validate.spi.ConceptSchemeCatalog;
import ai.protomolt.proto.validate.spi.PostalCodeCatalog;
import ai.protomolt.proto.validate.spi.TaxonomyCatalog;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

import static ai.protomolt.proto.validate.Violations.violation;

/**
 * Schema checks and runtime membership or grammar evaluation for rules backed by mounted catalogs:
 * {@code taxonomy} on {@code TreePath}, {@code concept_schemes} on {@code ConceptRef}, and
 * regional postal-code masks on {@code google.type.PostalAddress}.
 *
 * <p>Taxonomy and concept-scheme bindings compile statically because the binding is schema truth,
 * while mounted catalog contents are consulted per validation so live mount swaps take effect
 * without recompiling descriptor rules. Both fail closed when a declared catalog entry is
 * unmounted. Postal-code masks carry no schema option (the message type is the binding), so an
 * unmounted region leaves the postal code unchecked.
 */
final class CatalogChecks {

    static final String POSTAL_ADDRESS_TYPE = "google.type.PostalAddress";

    private static final String TREE_PATH_TYPE = "ai.protomolt.proto.types.v1.TreePath";
    private static final String CONCEPT_REF_TYPE = "ai.protomolt.proto.types.v1.ConceptRef";
    private static final String SEGMENTS_FIELD = "segments";
    private static final String SCHEME_ID_FIELD = "scheme_id";
    private static final String CONCEPT_ID_FIELD = "concept_id";
    private static final String REGION_CODE_FIELD = "region_code";
    private static final String POSTAL_CODE_FIELD = "postal_code";
    private static final int SCHEME_ID_FIELD_NUMBER = 1;
    private static final int CONCEPT_ID_FIELD_NUMBER = 2;
    private static final int MAX_SCHEME_ID_LENGTH = 200;

    private final TaxonomyCatalog taxonomies;
    private final PostalCodeCatalog postalCodes;
    private final ConceptSchemeCatalog conceptSchemes;

    CatalogChecks(
            TaxonomyCatalog taxonomies,
            PostalCodeCatalog postalCodes,
            ConceptSchemeCatalog conceptSchemes) {
        this.taxonomies = Objects.requireNonNull(taxonomies, "taxonomies");
        this.postalCodes = Objects.requireNonNull(postalCodes, "postalCodes");
        this.conceptSchemes = Objects.requireNonNull(conceptSchemes, "conceptSchemes");
    }

    /**
     * A {@code taxonomy} rule binds only to a singular or repeated field of the canonical
     * TreePath type, and only on the field itself. Declaring one anywhere else is a schema
     * error, not a silently ignored rule: a producer that thinks its paths are checked while
     * the validator skips them is the failure mode that reports success.
     */
    static void checkTaxonomy(FieldDescriptor field, FieldConstraints constraints) {
        if (nestedTaxonomy(constraints)) {
            throw new RuleCompilationException(
                    "taxonomy on field " + field.getFullName() + " must be declared on the"
                            + " TreePath field itself, not on repeated items or map entries");
        }
        String name = constraints.taxonomy().orElse(null);
        if (name == null) {
            return;
        }
        if (field.isMapField() || field.getJavaType() != FieldDescriptor.JavaType.MESSAGE
                || !TREE_PATH_TYPE.equals(field.getMessageType().getFullName())) {
            throw new RuleCompilationException(
                    "taxonomy \"" + name + "\" declared on field " + field.getFullName()
                            + ": only fields of " + TREE_PATH_TYPE + " take a taxonomy rule");
        }
    }

    /** Whether any nested (items/keys/values) constraints declare a taxonomy. */
    private static boolean nestedTaxonomy(FieldConstraints constraints) {
        return constraints.repeated().flatMap(RepeatedConstraints::items)
                .map(CatalogChecks::declaresTaxonomy).orElse(false)
                || constraints.map().map(m ->
                        m.keys().map(CatalogChecks::declaresTaxonomy).orElse(false)
                                || m.values().map(CatalogChecks::declaresTaxonomy).orElse(false))
                        .orElse(false);
    }

    private static boolean declaresTaxonomy(FieldConstraints constraints) {
        return constraints.taxonomy().isPresent() || nestedTaxonomy(constraints);
    }

    /**
     * A {@code concept_schemes} rule binds only to a singular or repeated field of the
     * canonical ConceptRef type, only on the field itself, and only with distinct slug ids.
     * As with taxonomies, a binding the walk would never apply is a schema error, not an
     * ignored rule.
     */
    static void checkConceptSchemes(FieldDescriptor field, FieldConstraints constraints) {
        if (nestedConceptSchemes(constraints)) {
            throw new RuleCompilationException(
                    "concept_schemes on field " + field.getFullName() + " must be declared on"
                            + " the ConceptRef field itself, not on repeated items or map entries");
        }
        List<String> bound = constraints.conceptSchemes();
        if (bound.isEmpty()) {
            return;
        }
        if (field.isMapField() || field.getJavaType() != FieldDescriptor.JavaType.MESSAGE
                || !CONCEPT_REF_TYPE.equals(field.getMessageType().getFullName())) {
            throw new RuleCompilationException(
                    "concept_schemes " + bound + " declared on field " + field.getFullName()
                            + ": only fields of " + CONCEPT_REF_TYPE
                            + " take a concept_schemes rule");
        }
        Set<String> seen = new HashSet<>();
        for (String schemeId : bound) {
            if (!Formats.isSlug(schemeId) || schemeId.length() > MAX_SCHEME_ID_LENGTH) {
                throw new RuleCompilationException(
                        "concept_schemes on field " + field.getFullName() + " names \""
                                + schemeId + "\", which is not a scheme id (a slug of at most"
                                + " 200 characters)");
            }
            if (!seen.add(schemeId)) {
                throw new RuleCompilationException(
                        "concept_schemes on field " + field.getFullName() + " names \""
                                + schemeId + "\" more than once");
            }
        }
    }

    /** Whether any nested (items/keys/values) constraints declare concept schemes. */
    private static boolean nestedConceptSchemes(FieldConstraints constraints) {
        return constraints.repeated().flatMap(RepeatedConstraints::items)
                .map(CatalogChecks::declaresConceptSchemes).orElse(false)
                || constraints.map().map(m ->
                        m.keys().map(CatalogChecks::declaresConceptSchemes).orElse(false)
                                || m.values().map(CatalogChecks::declaresConceptSchemes)
                                        .orElse(false))
                        .orElse(false);
    }

    private static boolean declaresConceptSchemes(FieldConstraints constraints) {
        return !constraints.conceptSchemes().isEmpty() || nestedConceptSchemes(constraints);
    }

    static RuleCompilationException conceptSchemesUnderMap(String bound, String where) {
        return new RuleCompilationException("concept_schemes on field " + bound
                + " is reachable under " + where
                + "; a bound ConceptRef may not sit under a map value");
    }

    /**
     * Evaluates the taxonomy membership rule on a populated TreePath value. Fail-closed by design:
     * a declared taxonomy the validator has no mount for refuses because a gate that cannot check
     * the declaration must never pronounce the value clean. An empty path is left to the type's
     * own structural rules, and the mounted version rides the violation as evidence.
     */
    void applyTaxonomy(
            FieldConstraints constraints,
            Object value,
            String path,
            List<ValidationResult.Violation> violations) {
        String name = constraints.taxonomy().orElse(null);
        if (name == null || !(value instanceof Message treePath)) {
            return;
        }
        FieldDescriptor segments = treePath.getDescriptorForType().findFieldByName(SEGMENTS_FIELD);
        @SuppressWarnings("unchecked")
        List<String> segmentValues = (List<String>) treePath.getField(segments);
        if (segmentValues.isEmpty()) {
            return;
        }
        String rendered = String.join("/", segmentValues);
        TaxonomyCatalog.Mounted mounted = taxonomies.taxonomy(name).orElse(null);
        if (mounted == null) {
            violations.add(violation(path, "taxonomy.unmounted",
                    "taxonomy \"" + name + "\" is not mounted; declared membership"
                            + " cannot be checked"));
            return;
        }
        if (!mounted.nodes().contains(rendered)) {
            violations.add(violation(path, "taxonomy.member",
                    "\"" + rendered + "\" is not a node of taxonomy \"" + name
                            + "\" at version " + mounted.version()));
        }
    }

    /**
     * Evaluates the concept-scheme membership rule on a populated ConceptRef value. The scheme
     * must be one the field binds, the bound scheme must be mounted (fail-closed:
     * {@code concept.unmounted}), and the concept must be a member of the mounted version
     * ({@code concept.member}, naming the scheme and version). A deprecated concept is still a
     * member. An empty scheme or concept id is left to the type's own required rules.
     */
    void applyConceptSchemes(
            FieldDescriptor field,
            FieldConstraints constraints,
            Object value,
            ValidationWalk.WalkFrame frame,
            List<ValidationResult.Violation> violations) {
        List<String> bound = constraints.conceptSchemes();
        if (bound.isEmpty() || !(value instanceof Message ref)) {
            return;
        }
        String path = frame.path();
        if (frame.underMap()) {
            throw conceptSchemesUnderMap(field.getFullName(), "the map value at " + path);
        }
        Descriptor type = ref.getDescriptorForType();
        FieldDescriptor schemeField = type.findFieldByName(SCHEME_ID_FIELD);
        FieldDescriptor conceptField = type.findFieldByName(CONCEPT_ID_FIELD);
        if (!conceptRefId(schemeField, SCHEME_ID_FIELD_NUMBER)
                || !conceptRefId(conceptField, CONCEPT_ID_FIELD_NUMBER)) {
            // A self-contained schema can declare its own type under ConceptRef's full name.
            violations.add(violation(path, "concept.shape",
                    "a concept_schemes value must be " + CONCEPT_REF_TYPE
                            + " with string scheme_id = 1 and string concept_id = 2"));
            return;
        }
        String schemeId = (String) ref.getField(schemeField);
        String conceptId = (String) ref.getField(conceptField);
        if (schemeId.isEmpty() || conceptId.isEmpty()) {
            return;
        }
        if (!bound.contains(schemeId)) {
            violations.add(violation(path, "concept.scheme",
                    "scheme \"" + schemeId + "\" is not one of the field's bound schemes "
                            + bound));
            return;
        }
        if (!conceptSchemes.decidesMembership()) {
            return;
        }
        ConceptSchemeCatalog.Mounted mounted = conceptSchemes.scheme(schemeId).orElse(null);
        if (mounted == null) {
            violations.add(violation(path, "concept.unmounted",
                    "concept scheme \"" + schemeId + "\" is not mounted; declared membership"
                            + " cannot be checked"));
            return;
        }
        if (!mounted.conceptIds().contains(conceptId)) {
            violations.add(violation(path, "concept.member",
                    "\"" + conceptId + "\" is not a concept of scheme \"" + schemeId
                            + "\" at version " + mounted.version()));
        }
    }

    /** Whether a ConceptRef id field has the canonical shape: a singular string at {@code number}. */
    private static boolean conceptRefId(FieldDescriptor field, int number) {
        return field != null && field.getNumber() == number && !field.isRepeated()
                && field.getJavaType() == FieldDescriptor.JavaType.STRING;
    }

    /**
     * Evaluates the operator-pack half of the PostalAddress contract: when the mounted pack
     * carries the address's region, a non-empty postal code must match one of the region's masks
     * ({@code N} a digit, {@code A} an uppercase letter, anything else literal; one linear scan
     * per mask, no operator-supplied patterns). An unmounted region leaves the code unchecked,
     * the data-free default.
     */
    void applyPostalGrammar(
            Message message,
            Descriptor descriptor,
            String path,
            List<ValidationResult.Violation> violations) {
        FieldDescriptor regionField = descriptor.findFieldByName(REGION_CODE_FIELD);
        FieldDescriptor codeField = descriptor.findFieldByName(POSTAL_CODE_FIELD);
        if (regionField == null || codeField == null
                || regionField.getJavaType() != FieldDescriptor.JavaType.STRING
                || codeField.getJavaType() != FieldDescriptor.JavaType.STRING) {
            return;
        }
        String code = (String) message.getField(codeField);
        if (code.isEmpty()) {
            return;
        }
        PostalCodeCatalog.Mounted mounted = postalCodes
                .region((String) message.getField(regionField)).orElse(null);
        if (mounted == null) {
            return;
        }
        for (String mask : mounted.masks()) {
            if (PostalMasks.matches(code, mask)) {
                return;
            }
        }
        violations.add(violation(
                path.isEmpty() ? POSTAL_CODE_FIELD : path + "." + POSTAL_CODE_FIELD,
                "postal.code_grammar",
                "postal code does not match the mounted grammar for region \""
                        + mounted.regionCode() + "\" at version " + mounted.version()));
    }
}
