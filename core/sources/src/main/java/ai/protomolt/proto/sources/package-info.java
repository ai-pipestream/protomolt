/**
 * The {@code .proto} source-set model and the compiler that turns it into runtime descriptors.
 *
 * <p>{@link ProtoSource} is one {@code .proto} file as text keyed by its import
 * path, and {@link ProtoSourceSet} is an immutable, insertion-ordered set of
 * them — the unit of work shared by the gather modules (which produce one), the
 * compiler here, and the publishers in
 * {@link ai.protomolt.proto.sources.publish}. {@link ProtoImports} extracts
 * import statements from source text without a full parse, for dependency
 * ordering and reachability.</p>
 *
 * <p>{@link ProtoSourceCompiler} compiles a set using Square Wire's schema
 * library rather than a {@code protoc} binary, staging sources on an in-memory
 * filesystem. It returns {@link CompiledProtos}, which carries both the encoded
 * {@code FileDescriptorSet} and the linked runtime descriptors indexed by
 * import path; failures surface as {@link ProtoCompilationException}. This is
 * the single compilation pipeline behind every text-based descriptor source.</p>
 *
 * <p>{@link ImportMap} and {@link ImportMapEntry} bind {@code .proto} import paths and
 * schema/ontology IRIs to local files with optional confined-root enforcement and SHA-256
 * digest locks, failing closed with {@link ImportMapException} when a mapped target is missing
 * or fails verification.</p>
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
