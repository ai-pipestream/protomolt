package ai.protomolt.proto.repo.spi;

import ai.protomolt.proto.repo.v1.Access;
import ai.protomolt.proto.repo.v1.AccessRule;
import ai.protomolt.proto.repo.v1.AccessRuleSet;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.Principal;
import com.google.protobuf.UnknownFieldSet;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DocumentSecurityTermsTest {

    private static AccessRule rule(String type, String identity, Access access) {
        return AccessRule.newBuilder().setIdentityType(type).setIdentity(identity).setAccess(access).build();
    }

    private static Principal principal(String type, String identity) {
        return Principal.newBuilder().setIdentityType(type).setIdentity(identity).build();
    }

    private static final DocumentSecurity SECURITY = DocumentSecurity.newBuilder()
            .addPermissions(rule("atlassian-group", "G-Staff", Access.ACCESS_READ))
            .addPermissions(rule("atlassian-account", "acc-w", Access.ACCESS_WRITE))
            .addPermissions(rule("atlassian-account", "acc-banned", Access.ACCESS_DENY))
            .addRequiredRuleSets(AccessRuleSet.newBuilder().setSource("confluence-owner:200")
                    .addRules(rule("atlassian-account", "Acc-1", Access.ACCESS_READ))
                    .addRules(rule("atlassian-group", "g-hr", Access.ACCESS_READ))
                    .addRules(rule("atlassian-account", "acc-x", Access.ACCESS_DENY)))
            .build();

    private static final List<Principal> CALLER_IDENTITIES = List.of(
            principal("atlassian-group", "g-staff"),
            principal("atlassian-account", "acc-1"),
            principal("atlassian-group", "g-hr"),
            principal("atlassian-account", "acc-w"),
            principal("atlassian-account", "acc-banned"),
            principal("atlassian-account", "acc-x"));

    @Test
    void unicodeGrantsAndDenialsMatchRepositoryPolicy() {
        var identities = Set.of(principal("key", "ibrahim"));
        var caller = new RepositoryCaller("reader", false, Set.of("acct"), identities);
        var terms = DocumentSecurityTerms.callerTerms(identities);
        var granted = DocumentSecurity.newBuilder()
                .addPermissions(rule("Key", "İbrahim", Access.ACCESS_READ)).build();
        var denied = granted.toBuilder().addPermissions(rule("Key", "İbrahim", Access.ACCESS_DENY)).build();

        assertThat(DocumentAccessPolicy.allows(caller, "acct", granted, List.of(), Access.ACCESS_READ)).isTrue();
        assertThat(DocumentSecurityTerms.of(granted, List.of()).reads(terms)).isTrue();
        assertThat(DocumentAccessPolicy.allows(caller, "acct", denied, List.of(), Access.ACCESS_READ)).isFalse();
        assertThat(DocumentSecurityTerms.of(denied, List.of()).reads(terms)).isFalse();
    }

    @Test
    void readRulesAllowDenyRulesFromAnywhereDenyAndEachSetIsAGate() {
        var terms = DocumentSecurityTerms.of(SECURITY, List.of());

        assertThat(terms.allow()).containsExactly("atlassian-group:g-staff");
        assertThat(terms.deny()).containsExactly("atlassian-account:acc-banned", "atlassian-account:acc-x");
        assertThat(terms.gates()).singleElement().satisfies(gate -> {
            assertThat(gate.source()).isEqualTo("confluence-owner:200");
            assertThat(gate.allow()).containsExactly("atlassian-account:acc-1", "atlassian-group:g-hr");
        });
    }

    @Test
    void termsAnswerWhatThePolicyAnswersForRead() {
        var terms = DocumentSecurityTerms.of(SECURITY, List.of());
        for (int mask = 0; mask < 1 << CALLER_IDENTITIES.size(); mask++) {
            Set<Principal> identities = new LinkedHashSet<>();
            for (int i = 0; i < CALLER_IDENTITIES.size(); i++) {
                if ((mask & 1 << i) != 0) {
                    Principal identity = CALLER_IDENTITIES.get(i);
                    identities.add(identity.toBuilder().setIdentity(identity.getIdentity().toUpperCase(Locale.ROOT)).build());
                }
            }
            var caller = new RepositoryCaller("reader", false, Set.of("acct"), identities);
            assertThat(terms.reads(DocumentSecurityTerms.callerTerms(identities)))
                    .as("identities %s", identities)
                    .isEqualTo(DocumentAccessPolicy.allows(caller, "acct", SECURITY, List.of(), Access.ACCESS_READ));
        }
    }

    @Test
    void colonsAndPercentsInIdentityTypesNeverCollideAcrossBoundaries() {
        var security = DocumentSecurity.newBuilder()
                .addPermissions(rule("a", "b:c", Access.ACCESS_READ))
                .addPermissions(rule("a%3ab", "c", Access.ACCESS_DENY))
                .addRequiredRuleSets(AccessRuleSet.newBuilder()
                        .setSource("gate:1")
                        .addRules(rule("urn:custom", "claim:read", Access.ACCESS_READ)))
                .build();
        var terms = DocumentSecurityTerms.of(security, List.of());

        assertThat(terms.allow()).containsExactly("a:b:c");
        assertThat(terms.deny()).containsExactly("a%253ab:c");
        assertThat(terms.gates().getFirst().allow()).containsExactly("urn%3acustom:claim:read");

        List<Principal> candidates = List.of(
                principal("a", "b:c"),
                principal("a:b", "c"),
                principal("a%3ab", "c"),
                principal("urn:custom", "claim:read"),
                principal("urn", "custom:claim:read"));
        for (int mask = 0; mask < 1 << candidates.size(); mask++) {
            Set<Principal> identities = new LinkedHashSet<>();
            for (int i = 0; i < candidates.size(); i++) {
                if ((mask & 1 << i) != 0) {
                    identities.add(candidates.get(i));
                }
            }
            var caller = new RepositoryCaller("reader", false, Set.of("acct"), identities);
            assertThat(terms.reads(DocumentSecurityTerms.callerTerms(identities)))
                    .as("identities %s", identities)
                    .isEqualTo(DocumentAccessPolicy.allows(caller, "acct", security, List.of(), Access.ACCESS_READ));
        }
    }

    @Test
    void callerTermsRejectsNullBlankOrUnknownFieldPrincipals() {
        UnknownFieldSet unknown = UnknownFieldSet.newBuilder()
                .addField(77, UnknownFieldSet.Field.newBuilder().addVarint(1L).build())
                .build();
        assertThatThrownBy(() -> DocumentSecurityTerms.callerTerms(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> DocumentSecurityTerms.callerTerms(Collections.singleton((Principal) null)))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DocumentSecurityTerms.callerTerms(Set.of(Principal.getDefaultInstance())))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DocumentSecurityTerms.callerTerms(Set.of(principal("", "acc-1"))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DocumentSecurityTerms.callerTerms(Set.of(principal(" ", "acc-1"))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DocumentSecurityTerms.callerTerms(Set.of(principal("email", ""))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DocumentSecurityTerms.callerTerms(Set.of(principal("email", " "))))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> DocumentSecurityTerms.callerTerms(
                Set.of(principal("email", "a@b.c").toBuilder().setUnknownFields(unknown).build())))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void ofAndReadsRejectNullAndMalformedPoliciesFailFast() {
        UnknownFieldSet unknown = UnknownFieldSet.newBuilder()
                .addField(99, UnknownFieldSet.Field.newBuilder().addVarint(1L).build())
                .build();
        DocumentSecurity valid = DocumentSecurity.newBuilder()
                .addPermissions(rule("atlassian-group", "g-staff", Access.ACCESS_READ))
                .build();
        DocumentSecurityTerms validTerms = DocumentSecurityTerms.of(valid, null);

        assertThatThrownBy(() -> DocumentSecurityTerms.of(null, List.of()))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> validTerms.reads(null))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new DocumentSecurityTerms.Gate(null, List.of()))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> DocumentSecurityTerms.of(valid.toBuilder().setUnknownFields(unknown).build(), List.of()))
                .isInstanceOf(RepositoryException.class);
        assertThatThrownBy(() -> DocumentSecurityTerms.of(valid.toBuilder()
                .addRequiredRuleSets(AccessRuleSet.newBuilder().setSource("gate:unknown").setUnknownFields(unknown))
                .build(), List.of()))
                .isInstanceOf(RepositoryException.class);
        assertThatThrownBy(() -> DocumentSecurityTerms.of(valid.toBuilder()
                .addRequiredRuleSets(AccessRuleSet.newBuilder().setSource("gate:bad-rule")
                        .addRules(rule("", "acc-1", Access.ACCESS_READ)))
                .build(), List.of()))
                .isInstanceOf(RepositoryException.class);
    }

    @Test
    void emptyAndNonReadingRequiredRuleSetsActAsDenyGates() {
        var identities = Set.of(principal("atlassian-group", "g-staff"), principal("atlassian-account", "acc-1"));
        var caller = new RepositoryCaller("reader", false, Set.of("acct"), identities);
        var callerTerms = DocumentSecurityTerms.callerTerms(identities);

        var emptyGate = DocumentSecurity.newBuilder()
                .addPermissions(rule("public", "public", Access.ACCESS_READ))
                .addPermissions(rule("atlassian-group", "g-staff", Access.ACCESS_READ))
                .addRequiredRuleSets(AccessRuleSet.newBuilder().setSource("confluence-owner:empty"))
                .build();
        var emptyGateTerms = DocumentSecurityTerms.of(emptyGate, List.of());

        assertThat(emptyGateTerms.allow()).containsExactly(DocumentSecurityTerms.PUBLIC, "atlassian-group:g-staff");
        assertThat(emptyGateTerms.gates()).singleElement().satisfies(gate -> {
            assertThat(gate.source()).isEqualTo("confluence-owner:empty");
            assertThat(gate.allow()).isEmpty();
        });
        assertThat(emptyGateTerms.reads(callerTerms)).isFalse();
        assertThat(DocumentAccessPolicy.allows(caller, "acct", emptyGate, List.of(), Access.ACCESS_READ)).isFalse();

        var matchingAndEmptyGate = emptyGate.toBuilder()
                .addRequiredRuleSets(0, SECURITY.getRequiredRuleSets(0))
                .build();
        var mixedTerms = DocumentSecurityTerms.of(matchingAndEmptyGate, List.of());
        assertThat(mixedTerms.gates()).hasSize(2);
        assertThat(mixedTerms.reads(callerTerms)).isFalse();
        assertThat(DocumentAccessPolicy.allows(caller, "acct", matchingAndEmptyGate, List.of(), Access.ACCESS_READ))
                .isFalse();

        var writeOnlyGate = DocumentSecurity.newBuilder()
                .addPermissions(rule("atlassian-group", "g-staff", Access.ACCESS_READ))
                .addRequiredRuleSets(AccessRuleSet.newBuilder().setSource("confluence-owner:write-only")
                        .addRules(rule("atlassian-account", "acc-1", Access.ACCESS_WRITE)))
                .build();
        var writeOnlyGateTerms = DocumentSecurityTerms.of(writeOnlyGate, List.of());
        assertThat(writeOnlyGateTerms.gates()).singleElement().satisfies(gate -> assertThat(gate.allow()).isEmpty());
        assertThat(writeOnlyGateTerms.reads(callerTerms)).isFalse();
        assertThat(DocumentAccessPolicy.allows(caller, "acct", writeOnlyGate, List.of(), Access.ACCESS_READ))
                .isFalse();
    }

    @Test
    void validatesInheritedEntriesOnlyWhenInheritanceIsEnabled() {
        var security = DocumentSecurity.newBuilder()
                .addPermissions(rule("public", "public", Access.ACCESS_READ)).build();
        var inherited = List.of(AccessRule.getDefaultInstance());
        assertThat(DocumentSecurityTerms.of(security, inherited).allow())
                .containsExactly(DocumentSecurityTerms.PUBLIC);
        assertThatThrownBy(() -> DocumentSecurityTerms.of(security.toBuilder().setInheritanceEnabled(true).build(),
                inherited)).isInstanceOfSatisfying(RepositoryException.class,
                        ex -> assertThat(ex.code()).isEqualTo(RepositoryException.Code.FAILED_PRECONDITION));
    }

    @Test
    void publicRulesMatchEveryCallerAndInheritedRulesCountWhenInheritanceIsOn() {
        var security = DocumentSecurity.newBuilder().setInheritanceEnabled(true).build();
        var inherited = new ArrayList<>(List.of(rule("public", "public", Access.ACCESS_READ)));
        var terms = DocumentSecurityTerms.of(security, inherited);

        assertThat(terms.allow()).containsExactly(DocumentSecurityTerms.PUBLIC);
        assertThat(terms.reads(DocumentSecurityTerms.callerTerms(Set.of()))).isTrue();
        assertThatThrownBy(() -> DocumentSecurityTerms.of(security, null)).isInstanceOf(RepositoryException.class);
        assertThatThrownBy(() -> DocumentSecurityTerms.of(DocumentSecurity.newBuilder()
                .addPermissions(rule("public", "someone", Access.ACCESS_READ)).build(), List.of()))
                .isInstanceOf(RepositoryException.class);
    }

    @Test
    void termsMatchThePolicyForEveryCallerSubsetAcrossDocumentShapes() {
        Map<String, DocumentSecurity> documents = new LinkedHashMap<>();
        documents.put("exhaustive:gated", SECURITY);
        documents.put("exhaustive:ungated", SECURITY.toBuilder().clearRequiredRuleSets().build());
        documents.put("exhaustive:empty-gate", SECURITY.toBuilder().clearRequiredRuleSets()
                .addRequiredRuleSets(AccessRuleSet.newBuilder().setSource("confluence-owner:empty")).build());
        documents.put("exhaustive:write-only", DocumentSecurity.newBuilder()
                .addPermissions(rule("atlassian-account", "acc-w", Access.ACCESS_WRITE)).build());
        documents.put("exhaustive:gate-only", DocumentSecurity.newBuilder()
                .addRequiredRuleSets(SECURITY.getRequiredRuleSets(0)).build());
        documents.put("exhaustive:no-rules", DocumentSecurity.getDefaultInstance());

        Map<String, DocumentSecurityTerms> terms = new LinkedHashMap<>();
        for (var document : documents.entrySet()) {
            terms.put(document.getKey(), DocumentSecurityTerms.of(document.getValue(), List.of()));
        }
        Set<Boolean> seen = new LinkedHashSet<>();
        for (int mask = 0; mask < 1 << CALLER_IDENTITIES.size(); mask++) {
            Set<Principal> identities = new LinkedHashSet<>();
            for (int i = 0; i < CALLER_IDENTITIES.size(); i++) {
                if ((mask & 1 << i) != 0) {
                    identities.add(CALLER_IDENTITIES.get(i));
                }
            }
            var caller = new RepositoryCaller("reader", false, Set.of("acct"), identities);
            for (var document : documents.entrySet()) {
                boolean allowed = DocumentAccessPolicy.allows(caller, "acct", document.getValue(), List.of(),
                        Access.ACCESS_READ);
                assertThat(terms.get(document.getKey()).reads(DocumentSecurityTerms.callerTerms(identities)))
                        .as("mask %d on %s", mask, document.getKey()).isEqualTo(allowed);
                seen.add(allowed);
            }
        }
        assertThat(seen).containsExactlyInAnyOrder(true, false);
    }
}
