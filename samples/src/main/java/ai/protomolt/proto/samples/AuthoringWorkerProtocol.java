package ai.protomolt.proto.samples;

import ai.protomolt.proto.delegation.v1.CheckEvidence;
import ai.protomolt.proto.delegation.v1.CheckVerdict;
import ai.protomolt.proto.samples.authoring.v1.AuthoringFixtureServiceGrpc;
import ai.protomolt.proto.samples.starter.v1.WorkflowAuthoringDeliverable;
import ai.protomolt.proto.workflow.authoring.v1.GetWorkflowAuthorContextResponse;
import ai.protomolt.proto.workflow.authoring.v1.PrepareWorkflowCandidateResponse;
import ai.protomolt.proto.validate.ProtoValidator;
import com.google.protobuf.Any;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import java.security.MessageDigest;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Descriptor and response checks shared by one-shot and persistent authoring runs. */
final class AuthoringWorkerProtocol {
    private static final String FIXTURE_SERVICE = AuthoringFixtureServiceGrpc.SERVICE_NAME;

    private AuthoringWorkerProtocol() {}

    /** Unary fixture RPC descriptors verified against the pinned author context. */
    record Methods(Descriptors.MethodDescriptor normalize, Descriptors.MethodDescriptor write) {}

    /** Verifies that reflected fixture descriptors match the pinned context and returns the unary RPCs. */
    static Methods methods(GetWorkflowAuthorContextResponse context, FileDescriptorSet reflected,
            String fixture)
            throws Exception {
        var pinned = FileDescriptorSet.parseFrom(context.getDescriptorSet());
        Map<String, FileDescriptorProto> originals = files(pinned);
        Map<String, FileDescriptorProto> discovered = files(reflected);
        FileDescriptorProto fixtureFile = originals.values().stream()
                .filter(file -> file.getServiceList().stream().anyMatch(service ->
                        (file.getPackage().isEmpty() ? "" : file.getPackage() + ".")
                                .concat(service.getName()).equals(FIXTURE_SERVICE)))
                .findFirst().orElse(null);
        require(fixtureFile != null, "pinned descriptors omit fixture service");
        compareClosure(fixtureFile.getName(), originals, discovered, new HashSet<>());
        var linked = link(fixtureFile.getName(), originals, new HashMap<>());
        var service = linked.findServiceByName("AuthoringFixtureService");
        require(service != null && service.getFullName().equals(FIXTURE_SERVICE),
                "fixture service descriptor differs");
        var normalize = service.findMethodByName("NormalizeText");
        var write = service.findMethodByName("WriteRecord");
        require(normalize != null && write != null && !normalize.isClientStreaming()
                        && !normalize.isServerStreaming() && !write.isClientStreaming()
                        && !write.isServerStreaming(), "fixture methods are not unary");
        Set<String> calls = new HashSet<>();
        context.getPermittedCallsList().forEach(call -> {
            if (call.getTarget().equals(fixture) && !call.getTls())
                calls.add(call.getMethod());
        });
        require(calls.contains(FIXTURE_SERVICE + "/NormalizeText")
                        && calls.contains(FIXTURE_SERVICE + "/WriteRecord"),
                "fixture calls are not permitted");
        return new Methods(normalize, write);
    }

    /** Validates a coordinator-prepared candidate against task, offer, preparation, and source digests. */
    static void verifyPrepared(PrepareWorkflowCandidateResponse response,
            GetWorkflowAuthorContextResponse context, String preparationId, byte[] source) {
        validate(response);
        var binding = response.getBinding();
        require(binding.getTaskId().equals(context.getTaskId())
                        && binding.getAttempt() == context.getAttempt() && binding.getRevision() == 1
                        && binding.getPreparationId().equals(preparationId)
                        && binding.getOfferEntrySha256().equals(context.getOfferEntrySha256())
                        && binding.getSourceSha256().equals(sha(source)),
                "preparation identity differs");
        WorkflowAuthoringDeliverable authored = response.getAuthored();
        validate(authored);
        require(authored.getExecutableSource().getSha256().equals(binding.getSourceSha256()),
                "prepared source differs");
        for (CheckEvidence check : authored.getDeliverable().getChecksList()) {
            require(check.getVerdict() == CheckVerdict.CHECK_VERDICT_PASSED,
                    "prepared check did not pass");
        }
    }

    private static Map<String, FileDescriptorProto> files(FileDescriptorSet set) {
        Map<String, FileDescriptorProto> result = new HashMap<>();
        for (var file : set.getFileList()) {
            require(!file.getName().isBlank() && result.putIfAbsent(file.getName(), file) == null,
                    "descriptor closure has duplicate or empty file names");
        }
        return result;
    }

    private static void compareClosure(String name, Map<String, FileDescriptorProto> pinned,
            Map<String, FileDescriptorProto> reflected, Set<String> seen) {
        if (!seen.add(name)) return;
        var expected = pinned.get(name);
        require(expected != null && expected.equals(reflected.get(name)),
                "reflected fixture descriptors differ from pinned context");
        expected.getDependencyList().forEach(dependency -> compareClosure(dependency, pinned, reflected, seen));
    }

    private static Descriptors.FileDescriptor link(String name, Map<String, FileDescriptorProto> files,
            Map<String, Descriptors.FileDescriptor> linked) throws Descriptors.DescriptorValidationException {
        return link(name, files, linked, new HashSet<>());
    }

    private static Descriptors.FileDescriptor link(String name, Map<String, FileDescriptorProto> files,
            Map<String, Descriptors.FileDescriptor> linked, Set<String> active)
            throws Descriptors.DescriptorValidationException {
        if (linked.containsKey(name)) return linked.get(name);
        require(active.add(name), "descriptor import cycle");
        var file = files.get(name);
        require(file != null, "descriptor import is absent");
        var dependencies = new Descriptors.FileDescriptor[file.getDependencyCount()];
        for (int i = 0; i < dependencies.length; i++) {
            dependencies[i] = link(file.getDependency(i), files, linked, active);
        }
        var resolved = Descriptors.FileDescriptor.buildFrom(file, dependencies);
        linked.put(name, resolved);
        active.remove(name);
        return resolved;
    }

    /** Rejects unknown fields and enforces schema validation rules on a protobuf response. */
    static void validate(Message message) {
        rejectUnknown(message);
        var result = ProtoValidator.forMessageType(message.getDescriptorForType()).validate(message);
        require(result.valid(), "invalid protobuf response");
    }

    private static void rejectUnknown(Message message) {
        require(message.getUnknownFields().asMap().isEmpty(), "unknown protobuf fields");
        if (message instanceof Any any && any.is(WorkflowAuthoringDeliverable.class)) {
            try {
                rejectUnknown(any.unpack(WorkflowAuthoringDeliverable.class));
            } catch (com.google.protobuf.InvalidProtocolBufferException malformed) {
                throw new IllegalStateException("malformed authored payload", malformed);
            }
        }
        for (var field : message.getAllFields().entrySet()) {
            if (field.getKey().getJavaType() != FieldDescriptor.JavaType.MESSAGE) continue;
            if (field.getKey().isRepeated()) {
                for (Object nested : (List<?>) field.getValue()) rejectUnknown((Message) nested);
            } else {
                rejectUnknown((Message) field.getValue());
            }
        }
    }

    /** Computes the lowercase hexadecimal SHA-256 digest of {@code bytes}. */
    static String sha(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (Exception impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    /** Computes the lowercase hexadecimal SHA-256 digest of deterministic protobuf bytes. */
    static String deterministicSha(Message message) {
        byte[] bytes = new byte[message.getSerializedSize()];
        CodedOutputStream output = CodedOutputStream.newInstance(bytes);
        output.useDeterministicSerialization();
        try {
            message.writeTo(output);
            output.checkNoSpaceLeft();
        } catch (java.io.IOException failure) {
            throw new IllegalStateException("could not serialize author offer", failure);
        }
        return sha(bytes);
    }

    /** Throws {@link IllegalStateException} with {@code message} when {@code condition} is false. */
    static void require(boolean condition, String message) {
        if (!condition) throw new IllegalStateException(message);
    }
}
