package ai.protomolt.proto.emit.parquet;

import static ai.protomolt.proto.emit.parquet.ParquetRendererProviderTest.assertRenderFailure;
import static ai.protomolt.proto.emit.parquet.ParquetRendererProviderTest.closedTestFile;
import static ai.protomolt.proto.emit.parquet.ParquetRendererProviderTest.descriptorRegistry;
import static ai.protomolt.proto.emit.parquet.ParquetRendererProviderTest.readAllGroups;
import static ai.protomolt.proto.emit.parquet.ParquetRendererProviderTest.renderToBytes;
import static ai.protomolt.proto.emit.parquet.ParquetRendererProviderTest.sampleTelemetry;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.emit.parquet.v1.ParquetRendererOptions;
import ai.protomolt.proto.emit.renderer.RenderFailure;
import ai.protomolt.proto.emit.renderer.RendererRegistry;
import ai.protomolt.proto.emit.renderer.RendererProvider;
import ai.protomolt.proto.projection.MessageProjection;
import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.OneofDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import com.google.protobuf.Parser;
import com.google.protobuf.UnknownFieldSet;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.parquet.example.data.Group;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Qualification tests for single-row and repeated-row declared {@link MessageProjection} Parquet
 * rendering, single-pass {@link RendererRegistry} execution, and lazy row-budget enforcement.
 */
class ParquetProjectedRendererTest {

    private static final String REPEATED_PROVIDER_ID = "ai.protomolt.emit.parquet.test.batch_items";
    private static final String PADDED_PROVIDER_ID = "ai.protomolt.emit.parquet.test.padded_items";
    private static final int PADDED_MAX_INPUT_BYTES = 512;
    private static final RendererRegistry.Authorization ALLOW = (cap, input, options) -> {};

    @BeforeAll
    static void ensureSchemas() throws Exception {
        ParquetRendererProviderTest.compileSchemas();
    }

    @Test
    void declaredSingleProjectionRendersAndFailsClosedOnInvalidOrWrongSource(@TempDir Path dir)
            throws Exception {
        Descriptor envDesc = closedTestFile.findMessageTypeByName("EnvelopeWithAny");
        Descriptor projEnvRowDesc = closedTestFile.findMessageTypeByName("ProjectedEnvelopeRow");
        MessageProjection singleProj =
                MessageProjection.forTarget(projEnvRowDesc, descriptorRegistry).orElseThrow();
        ParquetRendererProvider singleProjectedProvider = ParquetRendererProvider.projected(
                "ai.protomolt.emit.parquet.test.envelope_row",
                "pq.rendition.test.EnvelopeWithAny",
                envDesc,
                singleProj);

        DynamicMessage validEnv = DynamicMessage.newBuilder(envDesc)
                .setField(envDesc.findFieldByName("doc_id"), "env-42")
                .setField(envDesc.findFieldByName("version"), 7L)
                .build();
        Path envParquet = dir.resolve("projected-single.parquet");
        Files.write(
                envParquet,
                renderToBytes(
                        singleProjectedProvider,
                        validEnv,
                        ParquetRendererOptions.getDefaultInstance()));
        List<Group> singleRows = readAllGroups(envParquet);
        assertThat(singleRows).hasSize(1);
        assertThat(singleRows.getFirst().getString("doc_id", 0)).isEqualTo("env-42");
        assertThat(singleRows.getFirst().getLong("version", 0)).isEqualTo(7L);

        DynamicMessage zeroVersionEnv = DynamicMessage.newBuilder(envDesc)
                .setField(envDesc.findFieldByName("doc_id"), "env-bad")
                .setField(envDesc.findFieldByName("version"), 0L)
                .build();
        assertRenderFailure(
                RenderFailure.Kind.INVALID,
                "version",
                () -> singleProjectedProvider.check(
                        zeroVersionEnv, ParquetRendererOptions.getDefaultInstance()));

        Descriptor docDesc = closedTestFile.findMessageTypeByName("TelemetryDocument");
        assertRenderFailure(
                RenderFailure.Kind.UNSUPPORTED,
                "expects source type",
                () -> singleProjectedProvider.check(
                        sampleTelemetry(docDesc, false, false),
                        ParquetRendererOptions.getDefaultInstance()));
    }

    @Test
    void declaredRepeatedProjectionRendersMasksEmptyAndFailsClosedWithZeroBytes(@TempDir Path dir)
            throws Exception {
        Descriptor batchDesc = closedTestFile.findMessageTypeByName("BatchContainer");
        Descriptor itemDesc = closedTestFile.findMessageTypeByName("BatchItem");
        FieldDescriptor itemsField = batchDesc.findFieldByName("items");
        ParquetRendererProvider repeatedProvider = defaultRepeatedProvider();

        DynamicMessage batch = DynamicMessage.newBuilder(batchDesc)
                .setField(batchDesc.findFieldByName("batch_id"), "batch-9")
                .addRepeatedField(itemsField, batchItem(itemDesc, "item-1", 4L, "a@example.com"))
                .addRepeatedField(itemsField, batchItem(itemDesc, "item-2", 25L, "b@example.com"))
                .build();
        ParquetRendererOptions maskPii = ParquetRendererOptions.newBuilder()
                .addMaskedSensitivityClasses("pii")
                .build();
        Path batchParquet = dir.resolve("projected-batch.parquet");
        Files.write(batchParquet, renderToBytes(repeatedProvider, batch, maskPii));

        List<Group> batchRows = readAllGroups(batchParquet);
        assertThat(batchRows).hasSize(2);
        assertThat(batchRows.get(0).getString("item_id", 0)).isEqualTo("item-1");
        assertThat(batchRows.get(0).getLong("quantity", 0)).isEqualTo(4L);
        assertThat(batchRows.get(0).getLong("unit_divisor", 0)).isEqualTo(25L);
        assertThat(batchRows.get(0).getString("reviewer_email", 0)).isEqualTo("***");
        assertThat(batchRows.get(1).getString("item_id", 0)).isEqualTo("item-2");
        assertThat(batchRows.get(1).getLong("unit_divisor", 0)).isEqualTo(4L);

        DynamicMessage emptyBatch = DynamicMessage.newBuilder(batchDesc)
                .setField(batchDesc.findFieldByName("batch_id"), "batch-empty")
                .build();
        Path emptyBatchFile = dir.resolve("empty-batch.parquet");
        Files.write(
                emptyBatchFile,
                renderToBytes(
                        repeatedProvider,
                        emptyBatch,
                        ParquetRendererOptions.getDefaultInstance()));
        assertThat(readAllGroups(emptyBatchFile)).isEmpty();

        DynamicMessage zeroQuantityBatch = DynamicMessage.newBuilder(batchDesc)
                .setField(batchDesc.findFieldByName("batch_id"), "batch-div0")
                .addRepeatedField(itemsField, batchItem(itemDesc, "item-ok", 5L, "a@example.com"))
                .addRepeatedField(itemsField, batchItem(itemDesc, "item-div0", 0L, "b@example.com"))
                .build();
        ByteArrayOutputStream failedBatchOut = new ByteArrayOutputStream();
        assertRenderFailure(
                RenderFailure.Kind.UNSUPPORTED,
                "Row 1 failed declared projection",
                () -> repeatedProvider.render(
                        zeroQuantityBatch,
                        ParquetRendererOptions.getDefaultInstance(),
                        failedBatchOut,
                        () -> false));
        assertThat(failedBatchOut.size()).isZero();

        DynamicMessage blankItemBatch = DynamicMessage.newBuilder(batchDesc)
                .setField(batchDesc.findFieldByName("batch_id"), "batch-invalid-row")
                .addRepeatedField(itemsField, batchItem(itemDesc, "item-ok", 5L, "a@example.com"))
                .addRepeatedField(itemsField, batchItem(itemDesc, "", 5L, "b@example.com"))
                .build();
        assertRenderFailure(
                RenderFailure.Kind.INVALID,
                "Row 1",
                () -> repeatedProvider.check(
                        blankItemBatch, ParquetRendererOptions.getDefaultInstance()));
    }

    @Test
    void repeatedProjectionStopsBeforePoisonRowWhenBudgetTripsOnProviderAndRegistry() {
        Descriptor batchDesc = closedTestFile.findMessageTypeByName("BatchContainer");
        Descriptor itemDesc = closedTestFile.findMessageTypeByName("BatchItem");
        FieldDescriptor itemsField = batchDesc.findFieldByName("items");

        // Each padded row projects to about 1.3 KiB (item_id repeated 64 times); row 2 divides
        // by zero in CEL and would fail with UNSUPPORTED if ever pulled.
        DynamicMessage poisonTailBatch = DynamicMessage.newBuilder(batchDesc)
                .setField(batchDesc.findFieldByName("batch_id"), "batch-budget-poison")
                .addRepeatedField(
                        itemsField,
                        batchItem(itemDesc, "item-1-padding-alpha", 4L, "alice-long@example.com"))
                .addRepeatedField(
                        itemsField,
                        batchItem(itemDesc, "item-2-padding-bravo", 5L, "bravo-long@example.com"))
                .addRepeatedField(
                        itemsField,
                        batchItem(itemDesc, "item-div0", 0L, "charlie@example.com"))
                .build();
        assertThat(poisonTailBatch.getSerializedSize()).isLessThan(PADDED_MAX_INPUT_BYTES);

        // max_output_bytes = 10 and max_input_bytes = 512 -> maxUncompressedRowBytes =
        // max(8 * 10, 4 * 512) = 2048: row 0 fits, row 1 trips LIMIT, row 2 is never projected.
        ParquetRendererProvider paddedProvider =
                paddedRepeatedProvider(PADDED_PROVIDER_ID, PADDED_MAX_INPUT_BYTES,
                        ParquetRendererProvider.DEFAULT_MAX_OUTPUT_BYTES);
        RendererRegistry registry = new RendererRegistry(
                List.of(paddedProvider), Set.of(PADDED_PROVIDER_ID));
        ParquetRendererOptions tightOptions =
                ParquetRendererOptions.newBuilder().setMaxOutputBytes(10).build();
        List<Integer> checkProjectedRows = new ArrayList<>();
        assertRenderFailure(
                RenderFailure.Kind.LIMIT,
                "Cumulative uncompressed row payload exceeded bounded budget",
                () -> paddedProvider.check(
                        trackRowPulls(poisonTailBatch, itemsField, checkProjectedRows),
                        tightOptions));
        assertThat(checkProjectedRows).containsExactly(0, 1);

        List<Integer> renderProjectedRows = new ArrayList<>();
        ByteArrayOutputStream directOut = new ByteArrayOutputStream();
        assertRenderFailure(
                RenderFailure.Kind.LIMIT,
                "Cumulative uncompressed row payload exceeded bounded budget",
                () -> paddedProvider.render(
                        trackRowPulls(poisonTailBatch, itemsField, renderProjectedRows),
                        tightOptions,
                        directOut,
                        () -> false));
        assertThat(directOut.size()).isZero();
        assertThat(renderProjectedRows).containsExactly(0, 1);

        List<Integer> registryProjectedRows = new ArrayList<>();
        assertRenderFailure(
                RenderFailure.Kind.LIMIT,
                "Cumulative uncompressed row payload exceeded bounded budget",
                () -> registry.render(
                        PADDED_PROVIDER_ID,
                        trackRowPulls(poisonTailBatch, itemsField, registryProjectedRows),
                        tightOptions,
                        ALLOW,
                        () -> false));
        assertThat(registryProjectedRows).containsExactly(0, 1);

        // Also verify the provider-level maxOutputBytes ceiling with default options (used by
        // ListSaveAsCapabilities via RendererRegistry.check): the same 2048-byte budget.
        String tightId = PADDED_PROVIDER_ID + ".tight";
        ParquetRendererProvider tightProvider =
                paddedRepeatedProvider(tightId, PADDED_MAX_INPUT_BYTES, 10);
        RendererRegistry tightRegistry =
                new RendererRegistry(List.of(tightProvider), Set.of(tightId));
        List<Integer> capabilityCheckProjected = new ArrayList<>();
        assertRenderFailure(
                RenderFailure.Kind.LIMIT,
                "Cumulative uncompressed row payload exceeded bounded budget",
                () -> tightRegistry.check(
                        tightId,
                        trackRowPulls(poisonTailBatch, itemsField, capabilityCheckProjected),
                        ParquetRendererOptions.getDefaultInstance(),
                        ALLOW,
                        () -> false));
        assertThat(capabilityCheckProjected).containsExactly(0, 1);
    }

    @Test
    void exactFitArtifactWithAWideExcludedColumnRendersThroughTheRegistry() throws Exception {
        // #1066: the work budget is max(8 * artifact ceiling, 4 * input ceiling). A projected row
        // carries every target field, excluded columns included, so a budget sized from the
        // artifact ceiling alone refused this render at exactly its own measured size.
        Descriptor envDesc = closedTestFile.findMessageTypeByName("EnvelopeWithAny");
        Descriptor projEnvRowDesc = closedTestFile.findMessageTypeByName("ProjectedEnvelopeRow");
        MessageProjection singleProj =
                MessageProjection.forTarget(projEnvRowDesc, descriptorRegistry).orElseThrow();
        String providerId = "ai.protomolt.emit.parquet.test.envelope_row.exact_fit";
        ParquetRendererProvider provider = ParquetRendererProvider.projected(
                providerId, "pq.rendition.test.EnvelopeWithAny", envDesc, singleProj);
        RendererRegistry registry = new RendererRegistry(List.of(provider), Set.of(providerId));

        DynamicMessage wideEnvelope = DynamicMessage.newBuilder(envDesc)
                .setField(envDesc.findFieldByName("doc_id"), "a".repeat(32_000))
                .setField(envDesc.findFieldByName("version"), 1L)
                .build();
        ParquetRendererOptions versionOnly =
                ParquetRendererOptions.newBuilder().addColumns("version").build();
        ByteString measured = registry.render(
                providerId, wideEnvelope, versionOnly, ALLOW, () -> false);
        assertThat(measured.size()).isPositive().isLessThan(wideEnvelope.getSerializedSize());

        ParquetRendererOptions exactFit =
                versionOnly.toBuilder().setMaxOutputBytes(measured.size()).build();
        ByteString refit = registry.render(providerId, wideEnvelope, exactFit, ALLOW, () -> false);
        assertThat(refit).isEqualTo(measured);

        // One byte under the measured size is still a refusal of the artifact, not of its rows.
        ParquetRendererOptions oneUnder =
                versionOnly.toBuilder().setMaxOutputBytes(measured.size() - 1).build();
        assertRenderFailure(
                RenderFailure.Kind.LIMIT,
                "max_output_bytes",
                () -> registry.render(providerId, wideEnvelope, oneUnder, ALLOW, () -> false));
    }

    @Test
    void rendererRegistryRendersProjectedBatchInSinglePassAndPropagatesCheckCancellation(
            @TempDir Path dir) throws Exception {
        Descriptor batchDesc = closedTestFile.findMessageTypeByName("BatchContainer");
        Descriptor itemDesc = closedTestFile.findMessageTypeByName("BatchItem");
        FieldDescriptor itemsField = batchDesc.findFieldByName("items");
        ParquetRendererProvider repeatedProvider = defaultRepeatedProvider();
        RendererRegistry registry = new RendererRegistry(
                List.of(repeatedProvider), Set.of(REPEATED_PROVIDER_ID));

        DynamicMessage nominalBatch = DynamicMessage.newBuilder(batchDesc)
                .setField(batchDesc.findFieldByName("batch_id"), "batch-registry-once")
                .addRepeatedField(itemsField, batchItem(itemDesc, "item-1", 4L, "a@example.com"))
                .addRepeatedField(itemsField, batchItem(itemDesc, "item-2", 25L, "b@example.com"))
                .build();
        ParquetRendererOptions maskPii = ParquetRendererOptions.newBuilder()
                .addMaskedSensitivityClasses("pii")
                .build();
        List<Integer> projectedRows = new ArrayList<>();
        ByteString parquetBytes = registry.render(
                REPEATED_PROVIDER_ID,
                trackRowPulls(nominalBatch, itemsField, projectedRows),
                maskPii,
                ALLOW,
                () -> false);
        assertThat(projectedRows).containsExactly(0, 1);
        assertThat(parquetBytes.asReadOnlyByteBufferList().size()).isGreaterThan(1);

        class Receiver extends OutputStream implements RendererProvider.ArtifactTarget {
            ByteString artifact;
            @Override public void acceptArtifact(ByteString value) {
                assertThat(artifact).isNull();
                artifact = value;
            }
            @Override public void write(int value) {
                throw new AssertionError("Completed Parquet artifact copied to a chunk stream");
            }
        }
        var receiver = new Receiver();
        repeatedProvider.render(nominalBatch, maskPii, receiver, () -> false);
        assertThat(receiver.artifact).isEqualTo(parquetBytes);

        Path output = dir.resolve("registry-single-pass.parquet");
        Files.write(output, parquetBytes.toByteArray());
        List<Group> rows = readAllGroups(output);
        assertThat(rows).hasSize(2);
        assertThat(rows.get(0).getString("item_id", 0)).isEqualTo("item-1");
        assertThat(rows.get(0).getLong("unit_divisor", 0)).isEqualTo(25L);
        assertThat(rows.get(0).getString("reviewer_email", 0)).isEqualTo("***");
        assertThat(rows.get(1).getString("item_id", 0)).isEqualTo("item-2");
        assertThat(rows.get(1).getLong("unit_divisor", 0)).isEqualTo(4L);

        // Cancellation signaled as soon as row 0 is pulled during registry.check stops before
        // row 1's division-by-zero CEL expression runs.
        DynamicMessage cancelBeforePoison = DynamicMessage.newBuilder(batchDesc)
                .setField(batchDesc.findFieldByName("batch_id"), "batch-check-cancel")
                .addRepeatedField(itemsField, batchItem(itemDesc, "item-1", 4L, "a@example.com"))
                .addRepeatedField(itemsField, batchItem(itemDesc, "item-div0", 0L, "b@example.com"))
                .build();
        List<Integer> cancelledProjectedRows = new ArrayList<>();
        assertRenderFailure(
                RenderFailure.Kind.CANCELLED,
                "cancelled",
                () -> registry.check(
                        REPEATED_PROVIDER_ID,
                        trackRowPulls(cancelBeforePoison, itemsField, cancelledProjectedRows),
                        ParquetRendererOptions.getDefaultInstance(),
                        ALLOW,
                        () -> !cancelledProjectedRows.isEmpty()));
        assertThat(cancelledProjectedRows).containsExactly(0);
    }

    @Test
    void repeatedProjectionIsLazySoLaterRowsAreNotProjectedBeforeTheyAreWritten() throws Exception {
        Descriptor batchDesc = closedTestFile.findMessageTypeByName("BatchContainer");
        Descriptor itemDesc = closedTestFile.findMessageTypeByName("BatchItem");
        FieldDescriptor itemsField = batchDesc.findFieldByName("items");
        Descriptor batchRowDesc = closedTestFile.findMessageTypeByName("ProjectedBatchRow");
        MessageProjection itemProj =
                MessageProjection.forTarget(batchRowDesc, descriptorRegistry).orElseThrow();
        RepeatedProjectedRows mode = new RepeatedProjectedRows(batchDesc, itemsField, itemProj);

        DynamicMessage batch = DynamicMessage.newBuilder(batchDesc)
                .setField(batchDesc.findFieldByName("batch_id"), "batch-lazy")
                .addRepeatedField(itemsField, batchItem(itemDesc, "item-1", 4L, "a@example.com"))
                .addRepeatedField(itemsField, batchItem(itemDesc, "item-2", 5L, "b@example.com"))
                .addRepeatedField(itemsField, batchItem(itemDesc, "item-div0", 0L, "c@example.com"))
                .build();

        Iterable<Message> rows = mode.rows(batch, Set.of(), () -> false);
        Iterator<Message> iterator = rows.iterator();
        assertThat(iterator.next().getField(batchRowDesc.findFieldByName("item_id")))
                .isEqualTo("item-1");
        assertThat(iterator.next().getField(batchRowDesc.findFieldByName("item_id")))
                .isEqualTo("item-2");
        assertThatThrownBy(iterator::next)
                .isInstanceOfSatisfying(ParquetRowMode.UncheckedRenderFailure.class, carrier -> {
                    assertThat(carrier.failure().kind()).isEqualTo(RenderFailure.Kind.UNSUPPORTED);
                    assertThat(carrier.failure())
                            .hasMessageContaining("Row 2 failed declared projection");
                });
    }

    private static ParquetRendererProvider defaultRepeatedProvider() {
        Descriptor batchDesc = closedTestFile.findMessageTypeByName("BatchContainer");
        FieldDescriptor itemsField = batchDesc.findFieldByName("items");
        Descriptor batchRowDesc = closedTestFile.findMessageTypeByName("ProjectedBatchRow");
        MessageProjection itemProj =
                MessageProjection.forTarget(batchRowDesc, descriptorRegistry).orElseThrow();
        return ParquetRendererProvider.projectedRepeated(
                REPEATED_PROVIDER_ID,
                "pq.rendition.test.BatchContainer#items",
                batchDesc,
                itemsField,
                itemProj);
    }

    /** Repeated rows projected to {@code ProjectedPaddedBatchRow}, 64 times their element's width. */
    private static ParquetRendererProvider paddedRepeatedProvider(
            String providerId, int maxInputBytes, int maxOutputBytes) {
        Descriptor batchDesc = closedTestFile.findMessageTypeByName("BatchContainer");
        FieldDescriptor itemsField = batchDesc.findFieldByName("items");
        Descriptor paddedRowDesc = closedTestFile.findMessageTypeByName("ProjectedPaddedBatchRow");
        MessageProjection paddedProj =
                MessageProjection.forTarget(paddedRowDesc, descriptorRegistry).orElseThrow();
        return ParquetRendererProvider.projectedRepeated(
                providerId,
                "pq.rendition.test.BatchContainer#items",
                batchDesc,
                itemsField,
                paddedProj,
                maxInputBytes,
                maxOutputBytes);
    }

    private static DynamicMessage batchItem(
            Descriptor itemDesc, String itemId, long quantity, String email) {
        DynamicMessage.Builder b = DynamicMessage.newBuilder(itemDesc)
                .setField(itemDesc.findFieldByName("quantity"), quantity)
                .setField(itemDesc.findFieldByName("reviewer_email"), email);
        if (!itemId.isEmpty()) {
            b.setField(itemDesc.findFieldByName("item_id"), itemId);
        }
        return b.build();
    }

    /**
     * Records every {@link Message#getRepeatedField(FieldDescriptor, int)} pull on
     * {@code repeatedField} once container-level validation has finished and
     * {@link RepeatedProjectedRows#rows} begins streaming rows.
     */
    private static Message trackRowPulls(
            Message batch, FieldDescriptor repeatedField, List<Integer> pulledIndices) {
        return new ForwardingMessage(batch) {
            private int rootAllFieldsWalks;

            @Override
            public Map<FieldDescriptor, Object> getAllFields() {
                rootAllFieldsWalks++;
                return super.getAllFields();
            }

            @Override
            public Object getRepeatedField(FieldDescriptor field, int index) {
                // Skip the unknown-field scan and input rule validation before counting row pulls.
                if (rootAllFieldsWalks >= 2
                        && field.getNumber() == repeatedField.getNumber()
                        && field.getContainingType().getFullName()
                                .equals(repeatedField.getContainingType().getFullName())) {
                    pulledIndices.add(index);
                }
                return super.getRepeatedField(field, index);
            }
        };
    }

    private static class ForwardingMessage implements Message {
        private final Message delegate;

        private ForwardingMessage(Message delegate) {
            this.delegate = delegate;
        }

        @Override public Parser<? extends Message> getParserForType() { return delegate.getParserForType(); }
        @Override public ByteString toByteString() { return delegate.toByteString(); }
        @Override public byte[] toByteArray() { return delegate.toByteArray(); }
        @Override public void writeTo(OutputStream output) throws IOException { delegate.writeTo(output); }
        @Override public void writeTo(CodedOutputStream output) throws IOException { delegate.writeTo(output); }
        @Override public void writeDelimitedTo(OutputStream output) throws IOException { delegate.writeDelimitedTo(output); }
        @Override public int getSerializedSize() { return delegate.getSerializedSize(); }
        @Override public Builder newBuilderForType() { return delegate.newBuilderForType(); }
        @Override public Builder toBuilder() { return delegate.toBuilder(); }
        @Override public Message getDefaultInstanceForType() { return delegate.getDefaultInstanceForType(); }
        @Override public boolean isInitialized() { return delegate.isInitialized(); }
        @Override public List<String> findInitializationErrors() { return delegate.findInitializationErrors(); }
        @Override public String getInitializationErrorString() { return delegate.getInitializationErrorString(); }
        @Override public Descriptor getDescriptorForType() { return delegate.getDescriptorForType(); }
        @Override public Map<FieldDescriptor, Object> getAllFields() { return delegate.getAllFields(); }
        @Override public boolean hasOneof(OneofDescriptor oneof) { return delegate.hasOneof(oneof); }
        @Override public FieldDescriptor getOneofFieldDescriptor(OneofDescriptor oneof) { return delegate.getOneofFieldDescriptor(oneof); }
        @Override public boolean hasField(FieldDescriptor field) { return delegate.hasField(field); }
        @Override public Object getField(FieldDescriptor field) { return delegate.getField(field); }
        @Override public int getRepeatedFieldCount(FieldDescriptor field) { return delegate.getRepeatedFieldCount(field); }
        @Override public Object getRepeatedField(FieldDescriptor field, int index) { return delegate.getRepeatedField(field, index); }
        @Override public UnknownFieldSet getUnknownFields() { return delegate.getUnknownFields(); }
    }
}
