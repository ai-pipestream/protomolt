package ai.protomolt.proto.repo.catalog;

import ai.protomolt.proto.repo.catalog.CatalogRecords.Credential;
import ai.protomolt.proto.repo.catalog.CatalogRecords.ListedCredential;
import ai.protomolt.proto.repo.catalog.CatalogRecords.ListedOutcome;
import ai.protomolt.proto.repo.catalog.CatalogRecords.Outcome;
import ai.protomolt.proto.repo.catalog.CatalogRecords.OutcomeCursor;
import ai.protomolt.proto.repo.catalog.CatalogRecords.OutcomeFilter;
import ai.protomolt.proto.repo.catalog.CatalogRecords.OutboxSummary;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v2.CatalogEntry;
import ai.protomolt.proto.repo.v2.DocumentEvent;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.RecordedOutcome;
import ai.protomolt.proto.repo.v2.SaveRejection;
import ai.protomolt.proto.repo.v2.StoredManifest;
import ai.protomolt.proto.repo.v2.WriterCredential;
import ai.protomolt.proto.repo.v2.WriterGrant;
import com.google.protobuf.Timestamp;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Unit tests for {@link Catalog} administrative defaults, {@link CatalogRecords} invariants, and row decoders. */
class CatalogAdminQueriesTest {

    @Test void defaultAdminMethodsThrowUnsupportedOperationException() {
        Catalog minimal = minimalCatalog();
        assertThatThrownBy(() -> minimal.listGrants("acct", Optional.empty(), 10))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("grant listing");
        assertThatThrownBy(() -> minimal.listCredentials("issuer", Optional.empty(), 10))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("credential listing");
        assertThatThrownBy(() -> minimal.listRecentOutcomes("acct", OutcomeFilter.ALL, Optional.empty(), 10))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("outcome listing");
        assertThatThrownBy(() -> minimal.outboxSummary("acct"))
                .isInstanceOf(UnsupportedOperationException.class)
                .hasMessageContaining("outbox summary");
    }

    @Test void adminRecordsValidateNullsBlanksNulAndSummaryInvariants() {
        Instant now = Instant.ofEpochSecond(1_800_000_000L, 123_000);
        var cursor = new OutcomeCursor(now, "op-1");
        assertThat(cursor.recordedAt()).isEqualTo(now);
        assertThat(cursor.operationId()).isEqualTo("op-1");

        assertThatThrownBy(() -> new OutcomeCursor(null, "op")).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new OutcomeCursor(now, null)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new OutcomeCursor(now, " ")).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OutcomeCursor(now, "op\0")).isInstanceOf(IllegalArgumentException.class);

        var cred = new Credential(2L, "svc-writer", false);
        var listedCred = new ListedCredential(UUID.randomUUID(), cred);
        assertThat(listedCred.credential()).isEqualTo(cred);
        assertThatThrownBy(() -> new ListedCredential(null, cred)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new ListedCredential(UUID.randomUUID(), null)).isInstanceOf(NullPointerException.class);

        var outcome = new Outcome("0".repeat(64),
                RecordedOutcome.newBuilder().setRejection(SaveRejection.getDefaultInstance()).build(),
                Optional.empty());
        var listedOutcome = new ListedOutcome(outcome, cursor);
        assertThat(listedOutcome.cursor()).isEqualTo(cursor);
        assertThatThrownBy(() -> new ListedOutcome(null, cursor)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new ListedOutcome(outcome, null)).isInstanceOf(NullPointerException.class);

        var emptySummary = new OutboxSummary(0, Optional.empty(), now);
        assertThat(emptySummary.pendingAge()).isEqualTo(Duration.ZERO);
        var agedSummary = new OutboxSummary(3, Optional.of(now.minusSeconds(12)), now);
        assertThat(agedSummary.pendingAge()).isEqualTo(Duration.ofSeconds(12));
        var futureSummary = new OutboxSummary(1, Optional.of(now.plusSeconds(5)), now);
        assertThat(futureSummary.pendingAge()).isEqualTo(Duration.ZERO);

        assertThatThrownBy(() -> new OutboxSummary(-1, Optional.empty(), now))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OutboxSummary(0, Optional.of(now), now))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OutboxSummary(1, Optional.empty(), now))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new OutboxSummary(0, null, now)).isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> new OutboxSummary(0, Optional.empty(), null)).isInstanceOf(NullPointerException.class);
    }

    @Test void rowDecodersVerifyDigestsProtobufPayloadsAndIdentity() {
        var address = NodeAddress.newBuilder().setAccountId("acct").setGraphId("intake:acct")
                .setGraphAddressId("ds").setDocId("doc-1").build();
        var time = Timestamp.newBuilder().setSeconds(1_800_000_000L).setNanos(5000).build();

        var grantProto = WriterGrant.newBuilder().setGrantId("g-1").setAccountId("acct")
                .setCredential(WriterCredential.newBuilder().setIssuer("iss").setCredentialId(UUID.randomUUID().toString()))
                .setIntake(IntakeOrigin.newBuilder().setDatasourceId("ds")).build();
        byte[] grantBytes = grantProto.toByteArray();
        String grantSha = PostgresCatalogRows.sha256Hex(grantBytes);
        assertThat(PostgresCatalogRows.grant(grantBytes, grantSha, true).revoked()).isTrue();
        assertThatThrownBy(() -> PostgresCatalogRows.grant(null, grantSha, false))
                .isInstanceOf(CatalogDataLoss.class).hasMessageContaining("digest");
        assertThatThrownBy(() -> PostgresCatalogRows.grant(grantBytes, "0".repeat(64), false))
                .isInstanceOf(CatalogDataLoss.class).hasMessageContaining("digest");

        var entry = CatalogEntry.newBuilder().setDocId("doc-1")
                .setOwnership(OwnershipContext.newBuilder().setAccountId("acct").setDatasourceId("ds"))
                .setCommittedAt(time).build();
        byte[] entryBytes = entry.toByteArray();
        String entrySha = PostgresCatalogRows.sha256Hex(entryBytes);
        assertThat(PostgresCatalogRows.parseEntry(entryBytes, entrySha, address)).isEqualTo(entry);
        assertThatThrownBy(() -> PostgresCatalogRows.parseEntry(
                entryBytes, entrySha, address.toBuilder().setDocId("other").build()))
                .isInstanceOf(CatalogDataLoss.class).hasMessageContaining("identity");

        var manifest = StoredManifest.newBuilder().setAddress(address).setRevision(2).setCommittedAt(time).build();
        byte[] manifestBytes = manifest.toByteArray();
        String manifestSha = PostgresCatalogRows.sha256Hex(manifestBytes);
        assertThat(PostgresCatalogRows.parseManifest(manifestBytes, manifestSha, address, 2)).isEqualTo(manifest);
        assertThatThrownBy(() -> PostgresCatalogRows.parseManifest(manifestBytes, manifestSha, address, 3))
                .isInstanceOf(CatalogDataLoss.class).hasMessageContaining("another revision");

        var event = DocumentEvent.newBuilder().setEventId("ev-1").setAddress(address).setRevision(2).build();
        assertThat(PostgresCatalogRows.parseEvent(event.toByteArray())).isEqualTo(event);
        assertThatThrownBy(() -> PostgresCatalogRows.parseEvent(null))
                .isInstanceOf(CatalogDataLoss.class).hasMessageContaining("missing");
        assertThatThrownBy(() -> PostgresCatalogRows.parseEvent(new byte[]{(byte) 0xff}))
                .isInstanceOf(CatalogDataLoss.class).hasMessageContaining("does not decode");
    }

    @Test void adminQueryHelpersRejectNullCatalogBeforeExecution() {
        assertThatThrownBy(() -> PostgresCatalogAdminQueries.listGrants(null, "acct", Optional.empty(), 1))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> PostgresCatalogAdminQueries.listCredentials(null, "issuer", Optional.empty(), 1))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> PostgresCatalogAdminQueries.listRecentOutcomes(
                null, "acct", OutcomeFilter.ALL, Optional.empty(), 1))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> PostgresCatalogAdminQueries.outboxSummary(null, "acct"))
                .isInstanceOf(NullPointerException.class);
    }

    private static Catalog minimalCatalog() {
        return (Catalog) Proxy.newProxyInstance(
                Catalog.class.getClassLoader(),
                new Class<?>[]{Catalog.class},
                (proxy, method, args) -> {
                    if (method.isDefault()) {
                        return InvocationHandler.invokeDefault(proxy, method, args);
                    }
                    if ("close".equals(method.getName())) {
                        return null;
                    }
                    throw new AssertionError("Unexpected abstract method call: " + method.getName());
                });
    }
}
