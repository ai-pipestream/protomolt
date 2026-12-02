package ai.protomolt.proto.jobs.service;

import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.descriptors.MessageFingerprints;
import ai.protomolt.proto.jobs.service.PipelineJobCoordinator.Definition;
import ai.protomolt.proto.jobs.service.PipelineJobCoordinator.PipelineDefinitionException;
import ai.protomolt.proto.jobs.service.store.WorkflowRunRecord;
import ai.protomolt.proto.pipeline.PipelineChecker;
import ai.protomolt.proto.pipeline.PipelineExecutor;
import ai.protomolt.proto.pipeline.v1.Pipeline;
import ai.protomolt.proto.pipeline.v1.PipelineRunDefinition;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.MethodDescriptor;
import com.google.protobuf.Descriptors.ServiceDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Builds and reads the {@link PipelineRunDefinition} a durable pipeline run stores in
 * {@code workflow_run.pipeline_definition_pb}: the pipeline, its descriptor closure, the input
 * bytes and both fingerprints. Reading rebuilds the descriptors, re-checks the pipeline and
 * recomputes both fingerprints, and refuses a definition that does not reproduce what it
 * claims.
 */
final class PipelineRunCodec {

    /**
     * The longest chain of imports a run's descriptor set may hold, counted in files. The
     * walks in this class keep their own stack, but the expression compiler the checker uses
     * descends one frame per import, so an unbounded chain in a submitted set would end in a
     * stack overflow there. Real schemas import a few dozen files deep at most.
     */
    static final int MAX_IMPORT_DEPTH = 256;

    private PipelineRunCodec() {
    }

    static PipelineRunDefinition encodeDefinition(Pipeline pipeline, List<FileDescriptor> files,
                                                  DynamicMessage canonicalInput) {
        List<FileDescriptor> sortedRootFiles = files.stream()
                .sorted(Comparator.comparing(FileDescriptor::getName))
                .toList();
        Map<String, FileDescriptorProto> closure = new LinkedHashMap<>();
        Map<String, Integer> depths = new HashMap<>();
        for (FileDescriptor file : sortedRootFiles) {
            collectTopological(file, closure, depths);
        }
        PipelineRunDefinition.Builder definition = PipelineRunDefinition.newBuilder()
                .setPipeline(pipeline)
                .setDescriptorSet(FileDescriptorSet.newBuilder().addAllFile(closure.values()))
                .setInput(ByteString.copyFrom(
                        MessageFingerprints.deterministicBytes(canonicalInput)))
                .setPipelineFingerprint(
                        PipelineExecutor.pipelineFingerprint(pipeline, sortedRootFiles))
                .setInputFingerprint(PipelineExecutor.inputFingerprint(canonicalInput));
        for (FileDescriptor file : sortedRootFiles) {
            definition.addRootFiles(file.getName());
        }
        PipelineRunDefinition encoded = definition.build();
        // Refuse here what readDefinition would refuse, so nothing unreadable is stored.
        requireValid(encoded);
        return encoded;
    }

    static Definition readDefinition(WorkflowRunRecord job) {
        if (job == null || job.pipelineDefinition == null) {
            throw new PipelineDefinitionException("", "job has no stored pipeline definition");
        }
        PipelineRunDefinition stored;
        try {
            stored = PipelineRunDefinition.parseFrom(job.pipelineDefinition);
        } catch (InvalidProtocolBufferException e) {
            throw new PipelineDefinitionException("",
                    "stored pipeline definition is not a readable PipelineRunDefinition: "
                            + e.getMessage(), e);
        }
        return readDefinition(stored);
    }

    static Definition readDefinition(PipelineRunDefinition stored) {
        requireValid(stored);
        Pipeline pipeline = stored.getPipeline();
        Map<String, FileDescriptor> allBuilt = buildDescriptors(stored.getDescriptorSet());
        List<FileDescriptor> files =
                selectRootFiles(stored.getRootFilesList(), allBuilt, "stored descriptor set");
        verifyPipeline(pipeline, files);
        String computedPipelineFp = PipelineExecutor.pipelineFingerprint(pipeline, files);
        if (!computedPipelineFp.equals(stored.getPipelineFingerprint())) {
            throw new PipelineDefinitionException("",
                    "stored pipeline fingerprint does not match reconstructed pipeline and descriptors");
        }
        DescriptorRegistry registry = buildRegistry(files, null);
        Descriptor inputType = registry.findDescriptorByFullName(pipeline.getInputType());
        DynamicMessage input = decodeInput(inputType, stored.getInput());
        String computedInputFp = PipelineExecutor.inputFingerprint(input);
        if (!computedInputFp.equals(stored.getInputFingerprint())) {
            throw new PipelineDefinitionException("",
                    "stored input fingerprint does not match decoded input bytes");
        }
        return new Definition(pipeline, files, input, computedPipelineFp, computedInputFp);
    }

    /**
     * Links a descriptor set as a caller submitted it and selects its root files. Every file
     * in the set is built, so a set that names a file twice, leaves an import out or does not
     * build is refused even when the roots do not reach the faulty file.
     *
     * @param set the submitted descriptor set
     * @param rootFiles the names of the files the pipeline is defined against
     * @return the built root files, in the order named
     * @throws PipelineDefinitionException when the set does not link or lacks a root
     */
    static List<FileDescriptor> linkRootFiles(FileDescriptorSet set, List<String> rootFiles) {
        return selectRootFiles(rootFiles, buildDescriptors(set), "descriptor set");
    }

    static MethodDescriptor resolveMethod(List<FileDescriptor> files, String qualified) {
        int slash = qualified.indexOf('/');
        if (slash <= 0 || slash == qualified.length() - 1) {
            throw new IllegalArgumentException(
                    "method must be 'package.Service/Method'; got '" + qualified + "'");
        }
        String serviceName = qualified.substring(0, slash);
        String methodName = qualified.substring(slash + 1);
        for (FileDescriptor file : files) {
            for (ServiceDescriptor service : file.getServices()) {
                if (service.getFullName().equals(serviceName)) {
                    MethodDescriptor method = service.findMethodByName(methodName);
                    if (method != null) {
                        return method;
                    }
                }
            }
        }
        return null;
    }

    static DescriptorRegistry buildRegistry(List<FileDescriptor> files,
                                            DescriptorRegistry extraRegistry) {
        DescriptorRegistry registry = DescriptorRegistry.create();
        List<FileDescriptor> pending = new ArrayList<>(files);
        Set<String> seen = new LinkedHashSet<>();
        for (int i = 0; i < pending.size(); i++) {
            FileDescriptor file = pending.get(i);
            if (seen.add(file.getName())) {
                registry.registerFile(file);
                pending.addAll(file.getDependencies());
            }
        }
        if (extraRegistry != null) {
            // The run is defined against the descriptors it was submitted with. A type the
            // supplemental registry also defines, under any file name, never replaces them.
            for (Descriptor descriptor : extraRegistry.registeredDescriptors()) {
                if (!registry.isRegistered(descriptor.getFullName())) {
                    registry.register(descriptor);
                }
            }
        }
        return registry;
    }

    static boolean matchesDescriptor(Descriptor left, Descriptor right) {
        return left.getFullName().equals(right.getFullName())
                && DescriptorFingerprints.fingerprintOf(left)
                        .equals(DescriptorFingerprints.fingerprintOf(right));
    }

    private static void requireValid(PipelineRunDefinition stored) {
        ValidationResult result =
                ProtoValidator.forMessageType(PipelineRunDefinition.getDescriptor())
                        .validate(stored);
        if (!result.valid()) {
            ValidationResult.Violation first = result.violations().getFirst();
            throw new PipelineDefinitionException("",
                    "pipeline run definition is invalid at " + first.path() + ": "
                            + first.message());
        }
    }

    private static DynamicMessage decodeInput(Descriptor inputType, ByteString input) {
        try {
            return DynamicMessage.parseFrom(inputType, input);
        } catch (InvalidProtocolBufferException e) {
            throw new PipelineDefinitionException("",
                    "stored pipeline input cannot be decoded as "
                            + inputType.getFullName() + ": " + e.getMessage(), e);
        }
    }

    /**
     * Adds {@code root} and every file it imports to {@code out}, imports before importers,
     * refusing a chain deeper than {@link #MAX_IMPORT_DEPTH} as reading it back would. The
     * walk keeps its own stack: how deep an import chain runs is the submitter's choice, and
     * a long one must not exhaust the thread's.
     */
    private static void collectTopological(FileDescriptor root,
                                           Map<String, FileDescriptorProto> out,
                                           Map<String, Integer> depths) {
        if (out.containsKey(root.getName())) {
            return;
        }
        Deque<FileDescriptor> path = new ArrayDeque<>();
        Deque<Integer> nextImport = new ArrayDeque<>();
        path.push(root);
        nextImport.push(0);
        while (!path.isEmpty()) {
            FileDescriptor file = path.peek();
            List<FileDescriptor> imports = file.getDependencies();
            int next = nextImport.pop();
            while (next < imports.size() && out.containsKey(imports.get(next).getName())) {
                next++;
            }
            if (next < imports.size()) {
                // Linked descriptors cannot import in a cycle, so this file is not on the path.
                nextImport.push(next + 1);
                path.push(imports.get(next));
                nextImport.push(0);
                continue;
            }
            path.pop();
            int depth = 1;
            for (FileDescriptor imported : imports) {
                depth = Math.max(depth, depths.get(imported.getName()) + 1);
            }
            requireImportDepth(file.getName(), depth);
            depths.put(file.getName(), depth);
            out.put(file.getName(), file.toProto());
        }
    }

    private static Map<String, FileDescriptor> buildDescriptors(FileDescriptorSet set) {
        Map<String, FileDescriptorProto> protos = new LinkedHashMap<>();
        for (FileDescriptorProto proto : set.getFileList()) {
            // Two files under one name leave which of them an import resolves to undecided.
            if (protos.putIfAbsent(proto.getName(), proto) != null) {
                throw new PipelineDefinitionException("",
                        "descriptor set lists '" + proto.getName() + "' more than once");
            }
        }
        Map<String, FileDescriptor> built = new LinkedHashMap<>();
        Map<String, Integer> depths = new HashMap<>();
        for (FileDescriptorProto proto : set.getFileList()) {
            buildWithImports(proto, protos, built, depths);
        }
        return built;
    }

    /**
     * Builds {@code root} after every file it imports, adding each to {@code built}, and
     * refuses a chain deeper than {@link #MAX_IMPORT_DEPTH}. Like {@link #collectTopological},
     * the walk keeps its own stack, because the set and the depth of its import chains arrive
     * from a caller.
     */
    private static void buildWithImports(FileDescriptorProto root,
                                         Map<String, FileDescriptorProto> protos,
                                         Map<String, FileDescriptor> built,
                                         Map<String, Integer> depths) {
        if (built.containsKey(root.getName())) {
            return;
        }
        Deque<FileDescriptorProto> path = new ArrayDeque<>();
        Deque<Integer> nextImport = new ArrayDeque<>();
        Set<String> building = new HashSet<>();
        path.push(root);
        nextImport.push(0);
        building.add(root.getName());
        while (!path.isEmpty()) {
            FileDescriptorProto proto = path.peek();
            int next = nextImport.pop();
            FileDescriptorProto unbuilt = null;
            while (next < proto.getDependencyCount() && unbuilt == null) {
                String depName = proto.getDependency(next++);
                if (built.containsKey(depName)) {
                    continue;
                }
                unbuilt = protos.get(depName);
                if (unbuilt == null) {
                    throw new PipelineDefinitionException("",
                            "unresolved descriptor dependency '" + depName + "' required by '"
                                    + proto.getName() + "'");
                }
                if (!building.add(depName)) {
                    throw new PipelineDefinitionException("",
                            "cyclic descriptor dependency on '" + depName + "'");
                }
            }
            if (unbuilt != null) {
                nextImport.push(next);
                path.push(unbuilt);
                nextImport.push(0);
                continue;
            }
            path.pop();
            building.remove(proto.getName());
            FileDescriptor[] deps = new FileDescriptor[proto.getDependencyCount()];
            int depth = 1;
            for (int i = 0; i < deps.length; i++) {
                deps[i] = built.get(proto.getDependency(i));
                depth = Math.max(depth, depths.get(proto.getDependency(i)) + 1);
            }
            requireImportDepth(proto.getName(), depth);
            depths.put(proto.getName(), depth);
            try {
                built.put(proto.getName(), FileDescriptor.buildFrom(proto, deps));
            } catch (DescriptorValidationException e) {
                throw new PipelineDefinitionException("",
                        "descriptor set does not link '" + proto.getName() + "': "
                                + e.getMessage(), e);
            }
        }
    }

    private static void requireImportDepth(String file, int depth) {
        if (depth > MAX_IMPORT_DEPTH) {
            throw new PipelineDefinitionException("",
                    "descriptor set imports run deeper than " + MAX_IMPORT_DEPTH
                            + " files at '" + file + "'");
        }
    }

    private static List<FileDescriptor> selectRootFiles(List<String> rootFiles,
                                                        Map<String, FileDescriptor> allBuilt,
                                                        String setName) {
        List<FileDescriptor> selected = new ArrayList<>(rootFiles.size());
        for (String name : rootFiles) {
            FileDescriptor found = allBuilt.get(name);
            if (found == null) {
                throw new PipelineDefinitionException("",
                        "root file '" + name + "' is absent from the " + setName);
            }
            selected.add(found);
        }
        return List.copyOf(selected);
    }

    private static void verifyPipeline(Pipeline pipeline, List<FileDescriptor> files) {
        List<PipelineChecker.Finding> findings = new PipelineChecker().verify(pipeline, files);
        if (!findings.isEmpty()) {
            PipelineChecker.Finding first = findings.getFirst();
            throw new PipelineDefinitionException(first.step(),
                    "pipeline does not verify (" + findings.size() + " finding"
                            + (findings.size() == 1 ? "" : "s") + "); first: ["
                            + first.kind() + "] " + first.error());
        }
    }
}
