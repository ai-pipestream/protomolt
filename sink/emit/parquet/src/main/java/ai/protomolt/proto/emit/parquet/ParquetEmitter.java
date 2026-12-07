package ai.protomolt.proto.emit.parquet;

import ai.protomolt.proto.emit.Bundle;
import ai.protomolt.proto.emit.renderer.RenderFailure;
import ai.protomolt.proto.emit.renderer.RendererProvider;
import ai.protomolt.proto.meta.SensitivityMasker;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.api.WriteSupport;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.util.Objects;

/**
 * The first data-plane renderer: protobuf messages as a Parquet file, driven entirely by
 * the descriptor — dynamic and generated messages alike, no code generation, no native
 * Hadoop, no filesystem. The file is produced in memory and handed back as bytes (or a
 * {@link Bundle} entry), so where the data lands is always the caller's explicit act
 * through a sink — this module never chooses a destination, matching the toolkit's
 * message-data disk policy.
 *
 * <p>Every message is validated against the constraint and CEL rules its descriptor declares
 * before it is written (see {@link ai.protomolt.proto.validate.ProtoValidator}); the write
 * fails fast on the first violation. {@link ParquetExportOptions#withoutValidation()} opts
 * out.</p>
 */
public final class ParquetEmitter {

    private ParquetEmitter() {
    }

    /** Writes one Parquet file of {@code messages} (all instances of {@code descriptor}). */
    public static byte[] toBytes(Descriptor descriptor, Iterable<? extends Message> messages)
            throws IOException {
        return toBytes(descriptor, messages, ProtoParquetSchemas.FieldIdResolver.NONE);
    }

    /**
     * Writes with column ids stamped into the file schema — how table formats (Iceberg)
     * identify columns natively, no name-mapping fallback involved.
     */
    public static byte[] toBytes(Descriptor descriptor, Iterable<? extends Message> messages,
                                 ProtoParquetSchemas.FieldIdResolver ids)
            throws IOException {
        return toBytes(descriptor, messages, ids, ParquetExportOptions.NONE);
    }

    /**
     * Writes an export: only the projected columns, each message validated against its
     * descriptor's declared rules and then masked per {@code options}. Validation runs on the
     * original message, before masking, and the write fails on the first offending message.
     * See {@link ParquetExportOptions}.
     *
     * @throws RenderFailure with kind {@code UNSUPPORTED} when sensitivity masking cannot
     *         inspect a packed payload in a selected column
     * @throws IOException when a message violates its descriptor's rules and
     *         {@code options.skipValidation()} is {@code false}
     */
    public static byte[] toBytes(Descriptor descriptor, Iterable<? extends Message> messages,
                                 ProtoParquetSchemas.FieldIdResolver ids,
                                 ParquetExportOptions options)
            throws IOException {
        Objects.requireNonNull(descriptor, "descriptor");
        Objects.requireNonNull(messages, "messages");
        Objects.requireNonNull(options, "options");
        // One validator per file, not per message: rule compilation and CEL environment
        // setup happen here, the loop only evaluates.
        ProtoValidator validator = options.skipValidation()
                ? null : ProtoValidator.forMessageType(descriptor);
        InMemoryOutputFile output = new InMemoryOutputFile();
        try (ParquetWriter<Message> writer = new Builder(output,
                new ProtoParquetWriteSupport(descriptor, ids, options.columns()))
                .withCompressionCodec(CompressionCodecName.SNAPPY)
                // The non-Hadoop path, both halves: PlainParquetConfiguration keeps our
                // write support off Hadoop, and the codec factory keeps parquet's own
                // CodecFactory (which materializes a Hadoop Configuration) out of the
                // picture. Net effect: zero Hadoop classes load at run time.
                .withCodecFactory(new HadoopFreeCodecs())
                .withConf(new org.apache.parquet.conf.PlainParquetConfiguration())
                .build()) {
            int index = 0;
            for (Message message : messages) {
                if (!message.getDescriptorForType().getFullName()
                        .equals(descriptor.getFullName())) {
                    throw new IOException("Expected " + descriptor.getFullName() + " but got "
                            + message.getDescriptorForType().getFullName());
                }
                if (validator != null) {
                    ValidationResult result = validator.validate(message);
                    if (!result.valid()) {
                        throw validationFailure(descriptor, index, result);
                    }
                }
                writer.write(maskedFailClosed(message, options));
                index++;
            }
        }
        return output.bytes();
    }

    private static IOException validationFailure(Descriptor descriptor, int index,
                                                 ValidationResult result) {
        StringBuilder sb = new StringBuilder("Message ").append(index).append(" of type ")
                .append(descriptor.getFullName()).append(" failed validation:");
        for (ValidationResult.Violation violation : result.violations()) {
            sb.append(" [").append(violation.path()).append("] ")
                    .append(violation.ruleId()).append(": ").append(violation.message());
        }
        return new IOException(sb.toString());
    }

    /** The same file as a one-entry {@link Bundle}, ready for any sink. */
    public static Bundle bundle(String path, Descriptor descriptor,
                                Iterable<? extends Message> messages) throws IOException {
        return Bundle.builder().add(path, toBytes(descriptor, messages)).build();
    }

    /** An exported file (projection and masking applied) as a one-entry {@link Bundle}. */
    public static Bundle bundle(String path, Descriptor descriptor,
                                Iterable<? extends Message> messages,
                                ProtoParquetSchemas.FieldIdResolver ids,
                                ParquetExportOptions options) throws IOException {
        return Bundle.builder().add(path, toBytes(descriptor, messages, ids, options)).build();
    }

    /** Parameters governing one bounded rendition write in {@link #writeBounded}. */
    record BoundedWriteSpec(
            Descriptor descriptor,
            Iterable<? extends Message> messages,
            ParquetExportOptions options,
            long maxOutputBytes,
            long maxUncompressedRowBytes) {}

    /**
     * Bounded rendition write path shared by {@link ParquetRendererProvider}: streams rows from
     * {@code spec.messages()} under {@code maxUncompressedRowBytes}, applies sensitivity masking
     * failing closed on any unresolved packed payload, stages Parquet output in memory up to
     * {@code maxOutputBytes}, and writes to {@code target} only after the Parquet footer closes
     * cleanly. Refusals during staging emit zero bytes. Cancellation or I/O failure
     * during the final copy can leave a partial artifact on a direct target stream.
     */
    static void writeBounded(
            BoundedWriteSpec spec,
            OutputStream target,
            RendererProvider.Cancellation cancellation) throws IOException {
        Objects.requireNonNull(spec, "spec");
        Descriptor descriptor = Objects.requireNonNull(spec.descriptor(), "descriptor");
        Iterable<? extends Message> messages = Objects.requireNonNull(spec.messages(), "messages");
        ParquetExportOptions options = Objects.requireNonNull(spec.options(), "options");
        Objects.requireNonNull(target, "target");
        Objects.requireNonNull(cancellation, "cancellation");
        long maxOutputBytes = spec.maxOutputBytes();
        long maxUncompressedRowBytes = spec.maxUncompressedRowBytes();
        if (maxOutputBytes <= 0) {
            throw new RenderFailure(RenderFailure.Kind.INVALID,
                    "maxOutputBytes must be positive, got " + maxOutputBytes);
        }
        cancellation.check();
        ProtoValidator validator = options.skipValidation()
                ? null : ProtoValidator.forMessageType(descriptor);
        BoundedStreamOutputFile output =
                new BoundedStreamOutputFile(target, maxOutputBytes, cancellation);
        ParquetWriter<Message> writer = new Builder(output,
                new ProtoParquetWriteSupport(
                        descriptor, ProtoParquetSchemas.FieldIdResolver.NONE, options.columns()))
                .withCompressionCodec(CompressionCodecName.SNAPPY)
                .withCodecFactory(new HadoopFreeCodecs())
                .withConf(new org.apache.parquet.conf.PlainParquetConfiguration())
                .build();
        Throwable primaryFailure = null;
        try {
            int index = 0;
            long cumulativeRowBytes = 0L;
            for (Message message : messages) {
                cancellation.check();
                if (!message.getDescriptorForType().getFullName()
                        .equals(descriptor.getFullName())) {
                    throw new RenderFailure(RenderFailure.Kind.UNSUPPORTED,
                            "Expected " + descriptor.getFullName() + " but got "
                                    + message.getDescriptorForType().getFullName());
                }
                int rowSize = message.getSerializedSize();
                if (maxUncompressedRowBytes > 0
                        && rowSize > maxUncompressedRowBytes - cumulativeRowBytes) {
                    throw new RenderFailure(RenderFailure.Kind.LIMIT,
                            "Cumulative uncompressed row payload exceeded bounded budget ("
                                    + maxUncompressedRowBytes + " bytes)");
                }
                cumulativeRowBytes += rowSize;
                if (validator != null) {
                    ValidationResult result = validator.validate(message);
                    if (!result.valid()) {
                        throw new RenderFailure(RenderFailure.Kind.INVALID,
                                validationFailure(descriptor, index, result).getMessage());
                    }
                }
                Message rowToWrite;
                try {
                    rowToWrite = maskedFailClosed(message, options);
                } catch (IllegalArgumentException invalidMask) {
                    throw new RenderFailure(RenderFailure.Kind.INVALID, invalidMask.getMessage(), invalidMask);
                }
                cancellation.check();
                writer.write(rowToWrite);
                if (output.failure() != null) {
                    throw output.failure();
                }
                index++;
            }
        } catch (ParquetRowMode.UncheckedRenderFailure unchecked) {
            primaryFailure = unchecked.failure();
            output.abort();
            throw unchecked.failure();
        } catch (Throwable failure) {
            output.abort();
            if (output.failure() != null && !(failure instanceof RenderFailure)) {
                primaryFailure = output.failure();
                throw output.failure();
            }
            primaryFailure = failure;
            throw failure;
        } finally {
            closeBoundedWriter(writer, output, primaryFailure);
        }
        if (output.failure() != null) {
            throw output.failure();
        }
        output.commitToTarget();
    }

    private static void closeBoundedWriter(
            ParquetWriter<Message> writer,
            BoundedStreamOutputFile output,
            Throwable primaryFailure) throws IOException {
        try {
            writer.close();
        } catch (Throwable closeFailure) {
            if (primaryFailure == null) {
                if (output.failure() != null) {
                    throw output.failure();
                }
                if (closeFailure instanceof IOException io) {
                    throw io;
                }
                if (closeFailure instanceof RuntimeException re) {
                    throw re;
                }
                if (closeFailure instanceof Error err) {
                    throw err;
                }
                throw new IOException(closeFailure);
            }
        }
    }

    private static Message maskedFailClosed(Message message, ParquetExportOptions options)
            throws RenderFailure {
        if (!options.masks()) {
            return message;
        }
        SensitivityMasker.MaskResult result = SensitivityMasker.maskSelectedFields(message,
                options.maskClasses(), options.maskStrategy(), options.maskKey(),
                SensitivityMasker.importedTypes(message), options.columns());
        if (!result.unresolvedPaths().isEmpty()) {
            throw new RenderFailure(RenderFailure.Kind.UNSUPPORTED,
                    "Sensitivity masking could not inspect opaque payload paths: "
                            + result.unresolvedPaths());
        }
        return result.message();
    }

    private static final class Builder extends ParquetWriter.Builder<Message, Builder> {
        private final WriteSupport<Message> writeSupport;

        private Builder(OutputFile file, WriteSupport<Message> writeSupport) {
            super(file);
            this.writeSupport = writeSupport;
        }

        @Override
        protected Builder self() {
            return this;
        }

        @Override
        @Deprecated
        protected WriteSupport<Message> getWriteSupport(Configuration conf) {
            return writeSupport;
        }

        @Override
        protected WriteSupport<Message> getWriteSupport(
                org.apache.parquet.conf.ParquetConfiguration conf) {
            return writeSupport;
        }
    }

    /** Parquet only needs position tracking on write, so a heap buffer is a valid file. */
    private static final class InMemoryOutputFile implements OutputFile {
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();

        byte[] bytes() {
            return buffer.toByteArray();
        }

        @Override
        public PositionOutputStream create(long blockSizeHint) {
            return new PositionOutputStream() {
                private long position;

                @Override
                public long getPos() {
                    return position;
                }

                @Override
                public void write(int b) {
                    buffer.write(b);
                    position++;
                }

                @Override
                public void write(byte[] bytes, int offset, int length) {
                    buffer.write(bytes, offset, length);
                    position += length;
                }
            };
        }

        @Override
        public PositionOutputStream createOrOverwrite(long blockSizeHint) {
            buffer.reset();
            return create(blockSizeHint);
        }

        @Override
        public boolean supportsBlockSize() {
            return false;
        }

        @Override
        public long defaultBlockSize() {
            return 0;
        }
    }

    /**
     * Bounded {@link OutputFile} staging Parquet bytes in memory up to {@code maxOutputBytes} while
     * enforcing cooperative cancellation, committing to {@code target} only after the Parquet
     * footer completes cleanly.
     */
    private static final class BoundedStreamOutputFile implements OutputFile {
        private final OutputStream target;
        private final long maxOutputBytes;
        private final RendererProvider.Cancellation cancellation;
        private ByteString.Output staged;
        private boolean streamOpened;
        private boolean aborted;
        private RenderFailure failure;

        private BoundedStreamOutputFile(OutputStream target,
                                        long maxOutputBytes,
                                        RendererProvider.Cancellation cancellation) {
            this.target = target;
            this.maxOutputBytes = maxOutputBytes;
            this.cancellation = cancellation;
        }

        void abort() {
            this.aborted = true;
            this.staged = null;
        }

        private void abortWith(RenderFailure cause) {
            this.aborted = true;
            this.staged = null;
            this.failure = cause;
        }

        RenderFailure failure() {
            return failure;
        }

        void commitToTarget() throws IOException {
            if (aborted || staged == null) {
                return;
            }
            ByteString completed = staged.toByteString();
            staged = null;
            if (target instanceof RendererProvider.ArtifactTarget receiver) {
                cancellation.check();
                receiver.acceptArtifact(completed);
                return;
            }
            completed.writeTo(new OutputStream() {
                @Override
                public void write(int b) throws IOException {
                    cancellation.check();
                    target.write(b);
                }

                @Override
                public void write(byte[] b, int off, int len) throws IOException {
                    cancellation.check();
                    target.write(b, off, len);
                }
            });
            cancellation.check();
        }

        @Override
        public PositionOutputStream create(long blockSizeHint) throws IOException {
            if (streamOpened) {
                throw new IOException("Bounded Parquet output stream can only be opened once");
            }
            streamOpened = true;
            staged = ByteString.newOutput();
            return new PositionOutputStream() {
                private long position;

                @Override
                public long getPos() {
                    return position;
                }

                @Override
                public void write(int b) throws IOException {
                    if (aborted) {
                        return;
                    }
                    reserve(1);
                    staged.write(b);
                    position++;
                }

                @Override
                public void write(byte[] bytes, int offset, int length) throws IOException {
                    Objects.checkFromIndexSize(offset, length, bytes.length);
                    if (aborted || length == 0) {
                        return;
                    }
                    reserve(length);
                    staged.write(bytes, offset, length);
                    position += length;
                }

                @Override
                public void flush() throws IOException {
                    if (!aborted) {
                        cancellation.check();
                    }
                }

                private void reserve(int length) throws RenderFailure {
                    try {
                        cancellation.check();
                    } catch (RenderFailure cancelled) {
                        abortWith(cancelled);
                        throw cancelled;
                    }
                    if (length > maxOutputBytes - position) {
                        RenderFailure limit = new RenderFailure(
                                RenderFailure.Kind.LIMIT,
                                "Rendered Parquet artifact exceeded max_output_bytes ("
                                        + maxOutputBytes + " bytes)");
                        abortWith(limit);
                        throw limit;
                    }
                }
            };
        }

        @Override
        public PositionOutputStream createOrOverwrite(long blockSizeHint) throws IOException {
            return create(blockSizeHint);
        }

        @Override
        public boolean supportsBlockSize() {
            return false;
        }

        @Override
        public long defaultBlockSize() {
            return 0;
        }
    }
}
