package ai.protomolt.proto.sources;

import com.squareup.wire.schema.CoreLoader;
import com.squareup.wire.schema.CoreLoaderKt;
import com.squareup.wire.schema.ErrorCollector;
import com.squareup.wire.schema.Linker;
import com.squareup.wire.schema.Loader;
import com.squareup.wire.schema.Location;
import com.squareup.wire.schema.ProtoFile;
import com.squareup.wire.schema.Schema;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import com.squareup.wire.schema.internal.parser.ProtoParser;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Package-private Wire linker path used by {@link ProtoSourceCompiler} only when a
 * {@link ProtoSourceSet} declares schema or ontology IRI paths or imports (containing
 * {@code "://"}).
 *
 * <p>Standard relative {@code .proto} sets run through Wire's {@code SchemaLoader} over Jimfs.
 * Wire's {@code SchemaLoader} and {@code ProtoParser} normalize import strings through
 * {@code okio.Path}, which collapses {@code "://"} into {@code ":/"} and breaks IRI matching.
 * This helper restores exact authored IRI import strings on parsed {@link ProtoFileElement}
 * instances before invoking Wire's {@link Linker}.</p>
 */
final class IriProtoSourceLinker {

    static final String IRI_AUTHORITY_PREFIX = "://";

    private static final String SYNTHETIC_SOURCE_BASE = "/protos";
    private static final String SYNTHETIC_STRUCTURAL_BASE = "/structural";

    private IriProtoSourceLinker() {
    }

    static boolean requiresIriResolution(ProtoSourceSet sources) {
        for (ProtoSource source : sources.sources()) {
            if (source.path().indexOf(IRI_AUTHORITY_PREFIX) >= 0) {
                return true;
            }
            if (source.content().indexOf(IRI_AUTHORITY_PREFIX) < 0) {
                continue;
            }
            if (source.content().contains(IRI_AUTHORITY_PREFIX)) {
                for (String imported : ProtoImports.of(source.content())) {
                    if (imported.indexOf(IRI_AUTHORITY_PREFIX) >= 0) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    static Schema link(ProtoSourceSet sources, boolean stripOptions) throws ProtoCompilationException {
        String base = stripOptions ? SYNTHETIC_STRUCTURAL_BASE : SYNTHETIC_SOURCE_BASE;
        List<ProtoFile> files = parseSources(sources, base, stripOptions);
        try {
            ErrorCollector errors = new ErrorCollector();
            Linker linker = new Linker(new RuntimeProtoLoader(errors), errors, false, true);
            Schema schema = linker.link(files);
            errors.throwIfNonEmpty();
            return schema;
        } catch (Exception e) {
            throw new ProtoCompilationException("Failed to link proto sources: " + e.getMessage(), e);
        }
    }

    private static List<ProtoFile> parseSources(ProtoSourceSet sources, String base, boolean stripOptions)
            throws ProtoCompilationException {
        boolean needsFieldMask = !sources.contains(ProtoSourceCompiler.FIELD_MASK_PATH);
        List<ProtoFile> files = new ArrayList<>(sources.size() + (needsFieldMask ? 1 : 0));
        for (ProtoSource source : sources.sources()) {
            if (!isSafeImportKey(source.path())) {
                throw new ProtoCompilationException(
                        "Unsafe source path: " + source.path() + " (origin: " + source.origin() + ")");
            }
            String text = stripOptions
                    ? OptionStrippingRewriter.strip(source.path(), source.content())
                    : source.content();
            files.add(parseProtoFile(base, source.path(), text, source.content()));
        }
        if (needsFieldMask) {
            files.add(parseProtoFile(base, ProtoSourceCompiler.FIELD_MASK_PATH,
                    ProtoSourceCompiler.FIELD_MASK_PROTO, ProtoSourceCompiler.FIELD_MASK_PROTO));
        }
        return files;
    }

    private static ProtoFile parseProtoFile(String base, String path, String content, String originalContent)
            throws ProtoCompilationException {
        try {
            Location location = Location.get(base, path);
            ProtoFileElement element = restoreAuthoredImports(
                    ProtoParser.Companion.parse(location, content), originalContent);
            return ProtoFile.Companion.get(element);
        } catch (RuntimeException e) {
            throw new ProtoCompilationException(
                    "Failed to parse " + path + (e.getMessage() == null ? "" : ": " + e.getMessage()), e);
        }
    }

    /**
     * Restores exact authored IRI import strings after Wire's {@code ProtoParser} collapses
     * {@code "://"} to {@code ":/"} via {@code okio.Path}.
     */
    static ProtoFileElement restoreAuthoredImports(ProtoFileElement element, String originalContent) {
        if (originalContent.indexOf(IRI_AUTHORITY_PREFIX) < 0) {
            return element;
        }
        List<String> authored = ProtoImports.of(originalContent);
        if (authored.isEmpty()) {
            return element;
        }
        Map<String, String> collapsedToAuthored = HashMap.newHashMap(authored.size());
        for (String imp : authored) {
            String lookupPath = ProtoImports.lookupPath(imp);
            String previous = collapsedToAuthored.putIfAbsent(ProtoImports.wirePath(imp), lookupPath);
            if (previous != null && !previous.equals(lookupPath)) {
                throw new IllegalArgumentException("Imports '" + previous + "' and '" + lookupPath
                        + "' differ only in slashes and cannot be told apart");
            }
        }
        return new ProtoFileElement(
                element.getLocation(),
                element.getPackageName(),
                element.getSyntax(),
                remapImports(element.getImports(), collapsedToAuthored),
                remapImports(element.getPublicImports(), collapsedToAuthored),
                remapImports(element.getWeakImports(), collapsedToAuthored),
                element.getTypes(),
                element.getServices(),
                element.getExtendDeclarations(),
                element.getOptions());
    }

    private static List<String> remapImports(List<String> parsed, Map<String, String> remapping) {
        if (parsed.isEmpty()) {
            return parsed;
        }
        List<String> remapped = new ArrayList<>(parsed.size());
        for (String imp : parsed) {
            remapped.add(remapping.getOrDefault(imp, imp));
        }
        return remapped;
    }

    private static boolean isSafeImportKey(String path) {
        if (path.isBlank() || path.indexOf('\0') >= 0 || path.indexOf('\\') >= 0
                || path.startsWith("/") || path.endsWith("/")) {
            return false;
        }
        int schemeSep = path.indexOf(IRI_AUTHORITY_PREFIX);
        if (schemeSep > 0) {
            if (!isValidScheme(path, schemeSep)) {
                return false;
            }
            int authorityStart = schemeSep + IRI_AUTHORITY_PREFIX.length();
            if (authorityStart >= path.length()) {
                return false;
            }
            int firstSlash = path.indexOf('/', authorityStart);
            String authority = firstSlash < 0
                    ? path.substring(authorityStart)
                    : path.substring(authorityStart, firstSlash);
            if (authority.isEmpty() || ".".equals(authority) || "..".equals(authority)) {
                return false;
            }
            return firstSlash < 0 || hasSafeSlashSegments(path, firstSlash + 1);
        }
        return hasSafeSlashSegments(path, 0);
    }

    private static boolean isValidScheme(String text, int end) {
        if (!isAsciiLetter(text.charAt(0))) {
            return false;
        }
        for (int i = 1; i < end; i++) {
            char c = text.charAt(i);
            if (!isAsciiLetter(c) && (c < '0' || c > '9') && c != '+' && c != '-' && c != '.') {
                return false;
            }
        }
        return true;
    }

    private static boolean isAsciiLetter(char c) {
        return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z');
    }

    private static boolean hasSafeSlashSegments(String text, int start) {
        if (start >= text.length()) {
            return false;
        }
        int segStart = start;
        for (int i = start; i <= text.length(); i++) {
            if (i == text.length() || text.charAt(i) == '/') {
                int segLen = i - segStart;
                if (segLen == 0
                        || (segLen == 1 && text.charAt(segStart) == '.')
                        || (segLen == 2 && text.charAt(segStart) == '.' && text.charAt(segStart + 1) == '.')) {
                    return false;
                }
                segStart = i + 1;
            }
        }
        return true;
    }

    private record RuntimeProtoLoader(ErrorCollector errors) implements Loader {

        @Override
        public ProtoFile load(String path) {
            if (CoreLoaderKt.isWireRuntimeProto(path)) {
                return CoreLoader.INSTANCE.load(path);
            }
            errors.plusAssign("unable to find " + path);
            return ProtoFile.Companion.get(ProtoFileElement.Companion.empty(path));
        }

        @Override
        public Loader withErrors(ErrorCollector nextErrors) {
            return new RuntimeProtoLoader(nextErrors);
        }
    }
}
