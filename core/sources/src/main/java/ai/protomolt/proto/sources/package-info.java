/**
 * The {@code .proto} source-set model and the compiler that turns it into runtime descriptors.
 *
 * <p>{@link ProtoSource} is one {@code .proto} file as text keyed by its import
 * path, and {@link ProtoSourceSet} is an immutable, insertion-ordered set of
 * them: the unit of work shared by the gather modules (which produce one), the
 * compiler here, and the publishers in
 * {@link ai.protomolt.proto.sources.publish}. Duplicate import paths with
 * differing content fail with {@link ProtoSourceConflictException}.
 * {@link ProtoImports} extracts import statements from source text without a
 * full parse, for dependency ordering and reachability.</p>
 *
 * <p>{@link ProtoSourceCompiler} compiles a set using Square Wire's schema
 * library rather than a {@code protoc} binary, staging sources in memory so
 * compilation never touches disk. It returns {@link CompiledProtos}, which
 * carries both the encoded {@code FileDescriptorSet} and the linked runtime
 * descriptors indexed by import path; failures surface as
 * {@link ProtoCompilationException}. This is the single compilation pipeline
 * behind every text-based descriptor source.</p>
 *
 * <p>{@link ImportMap} binds {@code .proto} import paths and schema/ontology
 * IRIs to local files with default confined-root enforcement and optional
 * SHA-256 digest locks, failing closed with {@link ImportMapException} when a
 * mapped target is missing, escapes its confined root, or fails verification.</p>
 *
 * <p>Descriptors produced here are consumed through
 * {@link ai.protomolt.proto.descriptors.DescriptorRegistry} like any other.</p>
 *
 * <p>See the Gathering proto sources guide ({@code docs/acquire/gathering.md}).</p>
 */
@ApiStability(StabilityTier.STABLE)
package ai.protomolt.proto.sources;

import ai.protomolt.proto.descriptors.ApiStability;
import ai.protomolt.proto.descriptors.StabilityTier;
