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

    private static final Set<String> KNOWN = known();

    private final ProtoSourceSet sources;
    /** Package of each source by path, null until a name is asked for, which is rare. */
    private Map<String, String> packages;
    private final Set<String> extensions = new HashSet<>();

    CustomOptionNames(ProtoSourceSet sources) {
        this.sources = sources;
    }

    private static Set<String> known() {
        Set<String> names = new HashSet<>(List.of("default", "json_name"));
        for (Descriptor options : List.of(FileOptions.getDescriptor(), MessageOptions.getDescriptor(),
                FieldOptions.getDescriptor(), OneofOptions.getDescriptor(), EnumOptions.getDescriptor(),
                EnumValueOptions.getDescriptor(), ServiceOptions.getDescriptor(), MethodOptions.getDescriptor())) {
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
     */
    String qualify(String name, String path) throws ProtoCompilationException {
        if (packages == null) {
            packages = new HashMap<>();
            for (ProtoSource source : sources.sources()) {
                read(source);
            }
        }
        String scope = packages.get(path);
        while (!scope.isEmpty()) {
            String candidate = scope + '.' + name;
            if (extensions.contains(candidate)) {
                return '.' + candidate;
            }
            scope = scope.substring(0, Math.max(0, scope.lastIndexOf('.')));
        }
        return '.' + name;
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
            }
        }
    }
}
