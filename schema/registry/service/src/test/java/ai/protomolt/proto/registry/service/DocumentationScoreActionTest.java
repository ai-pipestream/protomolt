package ai.protomolt.proto.registry.service;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.registry.DocumentationScore;
import ai.protomolt.proto.registry.RegistryStoreException;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.registry.StoredSchema;
import ai.protomolt.proto.schema.registry.v1.DocumentationScoreRequest;
import ai.protomolt.proto.schema.registry.v1.DocumentationScoreResponse;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Optional;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class DocumentationScoreActionTest {
    private static final String NAME = DocumentationScoreAction.NAME;
    private static final String SUBJECT = "demo/v1/items.proto";
    private static final Caller READER = Caller.scoped("reader", Set.of(Scopes.SCHEMA_READ));
    private final RegistryStoreException unavailable = new RegistryStoreException("private store detail");

    private final ActionCatalog catalog = ActionCatalog.empty(ActionContext.create())
            .register(new DocumentationScoreAction(versions()));

    private SchemaRegistryStore versions() {
        return (SchemaRegistryStore) Proxy.newProxyInstance(getClass().getClassLoader(),
                new Class<?>[]{SchemaRegistryStore.class}, (proxy, method, args) -> {
                    assertThat(method.getName()).isEqualTo("version");
                    assertThat(args[0]).isEqualTo(SUBJECT);
                    int version = (int) args[1];
                    Optional<DocumentationScore> snapshot = switch (version) {
                        case 1 -> Optional.of(new DocumentationScore(2, 7, true, false, true, 3));
                        case 2 -> Optional.empty();
                        case 3 -> Optional.of(new DocumentationScore(0, 0, false, false, false, 0));
                        default -> throw unavailable;
                    };
                    return Optional.of(new StoredSchema(SUBJECT, version, version, "", List.of(), "hash", snapshot));
                });
    }

    private DocumentationScoreRequest request(int version) {
        return DocumentationScoreRequest.newBuilder().setSubject(SUBJECT).setVersion(version).build();
    }

    private DocumentationScoreResponse read(int version) throws ActionException {
        return (DocumentationScoreResponse) catalog.execute(NAME, request(version), READER);
    }

    @Test
    void readsOnlyTheRequestedSnapshotAndPreservesAllEvidence() throws Exception {
        var result = read(1);
        assertThat(result.getSubject()).isEqualTo(SUBJECT);
        assertThat(result.getVersion()).isOne();
        var score = result.getScore();
        assertThat(score.getDocumented()).isEqualTo(2);
        assertThat(score.getEligible()).isEqualTo(7);
        assertThat(score.getOwner()).isTrue();
        assertThat(score.getLicense()).isFalse();
        assertThat(score.getVersionNotes()).isTrue();
        assertThat(score.getReusedBy()).isEqualTo(3);
        assertThat(score.getCoveragePoints()).isEqualTo(17);
        assertThat(score.getMetadataPoints()).isEqualTo(20);
        assertThat(score.getReusePoints()).isEqualTo(10);
        assertThat(score.getTotal()).isEqualTo(47);
    }

    @Test
    void distinguishesMissingEvidenceFromMeasuredZeroAndStoreFailure() throws Exception {
        assertThat(read(2).hasScore()).isFalse();
        var measured = read(3);
        assertThat(measured.hasScore()).isTrue();
        assertThat(measured.getScore().getTotal()).isZero();
        assertThatThrownBy(() -> read(4)).isInstanceOfSatisfying(ActionException.class, failure -> {
            assertThat(failure.code()).isEqualTo("score-read-failed");
            assertThat(failure).hasCause(unavailable).hasMessageNotContaining("private store detail");
        });
    }

    @Test
    void requiresReadScopeAndAValidVersionIdentityBeforeLookingUpEvidence() {
        var writer = Caller.scoped("writer", Set.of(Scopes.SCHEMA_WRITE));
        assertThatThrownBy(() -> catalog.execute(NAME, request(1), writer))
                .isInstanceOfSatisfying(ActionException.class,
                        failure -> assertThat(failure.code()).isEqualTo("permission-denied"));
        for (var invalid : List.of(request(-1), request(0), request(1).toBuilder().clearSubject().build(),
                request(1).toBuilder().setSubject(" ").build(), request(1).toBuilder().setSubject("..").build())) {
            assertThatThrownBy(() -> catalog.execute(NAME, invalid, READER))
                    .isInstanceOfSatisfying(ActionException.class,
                            failure -> assertThat(failure.code()).isEqualTo("invalid-input"));
        }
    }
}
