package ai.protomolt.proto.sources;

import com.google.protobuf.DescriptorProtos.EnumOptions;
import com.google.protobuf.DescriptorProtos.EnumValueOptions;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileOptions;
import com.google.protobuf.DescriptorProtos.MessageOptions;
import com.google.protobuf.DescriptorProtos.MethodOptions;
import com.google.protobuf.DescriptorProtos.OneofOptions;
import com.google.protobuf.DescriptorProtos.ServiceOptions;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.squareup.wire.schema.Location;
import com.squareup.wire.schema.internal.parser.ExtendElement;
import com.squareup.wire.schema.internal.parser.FieldElement;
import com.squareup.wire.schema.internal.parser.ProtoFileElement;
import com.squareup.wire.schema.internal.parser.ProtoParser;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Qualifies the name of a custom option that is also the name of an option {@code protoc} knows.
 *
 * <p>Wire tells options apart by name only, without the parentheses: {@code (default)} is the
 * default of the field to it, and {@code (packed)} the option of {@code descriptor.proto}.</p>
 */
final class CustomOptionNames {

    private static final List<Descriptor> OPTIONS = List.of(FileOptions.getDescriptor(),
            MessageOptions.getDescriptor(), FieldOptions.getDescriptor(), OneofOptions.getDescriptor(),
            EnumOptions.getDescriptor(), EnumValueOptions.getDescriptor(), ServiceOptions.getDescriptor(),
            MethodOptions.getDescriptor());
    private static final Set<String> KNOWN = known();

    private final ProtoSourceSet sources;
    /** Package of each source by path, null until a name is asked for, which is rare. */
    private Map<String, String> packages;
    private final Set<String> extensions = new HashSet<>();
    /** Extensions without a package that Wire cannot tell from the option they are named like. */
    private final Set<String> indistinct = new HashSet<>();

    CustomOptionNames(ProtoSourceSet sources) {
        this.sources = sources;
    }

    private static Set<String> known() {
        Set<String> names = new HashSet<>(List.of("default", "json_name"));
        for (Descriptor options : OPTIONS) {
            for (FieldDescriptor field : options.getFields()) {
                names.add(field.getName());
            }
        }
        return Set.copyOf(names);
    }

    static boolean isKnownToProtoc(String name) {
        return KNOWN.contains(name);
    }

    /**
     * The full name of the extension {@code name} stands for in the source {@code path}: the one in
     * its package or in the nearest package around it. A name that stands for none becomes one Wire
     * reports as unknown.
     *
     * @throws ProtoCompilationException if the extension has no package and extends the options that
     *                                   have one of its name
     */
    String qualify(String name, String path) throws ProtoCompilationException {
        readOnce();
        String scope = packages.get(path);
        while (!scope.isEmpty()) {
            String candidate = scope + '.' + name;
            if (extensions.contains(candidate)) {
                return '.' + candidate;
            }
            scope = scope.substring(0, Math.max(0, scope.lastIndexOf('.')));
        }
        return qualifyWithoutPackage(name, path);
    }

    /** Like {@link #qualify}, for a name that is written with a dot in front. */
    String qualifyWithoutPackage(String name, String path) throws ProtoCompilationException {
        readOnce();
        if (indistinct.contains(name)) {
            throw new ProtoCompilationException("The custom option (" + name + ") in " + path
                    + " is declared without a package, so it cannot be told from the option " + name
                    + " of descriptor.proto; declare it in a package");
        }
        return '.' + name;
    }

    private void readOnce() throws ProtoCompilationException {
        if (packages == null) {
            packages = new HashMap<>();
            for (ProtoSource source : sources.sources()) {
                read(source);
            }
        }
    }

    private static boolean hasOption(String extended, String name) {
        String message = extended.startsWith(".") ? extended.substring(1) : extended;
        return OPTIONS.stream().anyMatch(options -> options.getFullName().equals(message)
                && options.findFieldByName(name) != null);
    }

    private void read(ProtoSource source) throws ProtoCompilationException {
        ProtoFileElement file;
        try {
            file = ProtoParser.Companion.parse(Location.get(source.path()), source.content());
        } catch (RuntimeException e) {
            throw new ProtoCompilationException("Failed to parse " + source.path()
                    + (e.getMessage() == null ? "" : ": " + e.getMessage()), e);
        }
        String packageName = file.getPackageName() == null ? "" : file.getPackageName();
        packages.put(source.path(), packageName);
        String prefix = packageName.isEmpty() ? "" : packageName + '.';
        for (ExtendElement extend : file.getExtendDeclarations()) {
            for (FieldElement extension : extend.getFields()) {
                extensions.add(prefix + extension.getName());
                if (packageName.isEmpty() && hasOption(extend.getName(), extension.getName())) {
                    indistinct.add(extension.getName());
                }
            }
        }
    }
}
