package ai.protomolt.proto.registry;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumDescriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.GenericDescriptor;
import com.google.protobuf.Descriptors.OneofDescriptor;
import com.google.protobuf.Descriptors.ServiceDescriptor;

import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static ai.protomolt.proto.registry.ProtocNames.describe;
import static ai.protomolt.proto.registry.ProtocNames.refused;

/**
 * The one table of names protoc keeps for a file and everything it imports. protobuf-java has a
 * table for each file. It therefore links two files that define one name, it does not look at the
 * names of oneofs, and it takes an enum value for a member of its enum, while protoc puts it next
 * to the enum: two enums of one scope cannot both have a value {@code UNKNOWN}.
 */
final class ProtocSymbolTable {

    private final Map<String, FileDescriptor> packages = new HashMap<>();
    private final Map<String, GenericDescriptor> symbols = new HashMap<>();

    private ProtocSymbolTable() {
    }

    /**
     * Checks that no name is defined twice in {@code files}.
     *
     * @throws IllegalArgumentException if one is, with both definitions
     */
    static void check(Collection<FileDescriptor> files) {
        ProtocSymbolTable table = new ProtocSymbolTable();
        for (FileDescriptor file : files) {
            table.addPackage(file);
        }
        for (FileDescriptor file : files) {
            String scope = file.getPackage();
            file.getMessageTypes().forEach(table::addMessage);
            table.addEnums(file.getEnumTypes(), scope);
            table.addAll(file.getExtensions());
            for (ServiceDescriptor service : file.getServices()) {
                table.add(service.getFullName(), service);
                table.addAll(service.getMethods());
            }
        }
    }

    /** A package defines each of its outer packages too. */
    private void addPackage(FileDescriptor file) {
        String name = file.getPackage();
        for (int end = name.length(); end > 0; end = name.lastIndexOf('.', end - 1)) {
            packages.putIfAbsent(name.substring(0, end), file);
        }
    }

    private void addMessage(Descriptor message) {
        add(message.getFullName(), message);
        addAll(message.getFields());
        for (OneofDescriptor oneof : message.getOneofs()) {
            if (!isSynthetic(oneof)) {
                add(oneof.getFullName(), oneof);
            }
        }
        addAll(message.getExtensions());
        addEnums(message.getEnumTypes(), message.getFullName());
        message.getNestedTypes().forEach(this::addMessage);
    }

    /** The oneof of a proto3 optional field is not in the text; protoc finds a free name for it. */
    private static boolean isSynthetic(OneofDescriptor oneof) {
        return oneof.getFieldCount() == 1 && oneof.getField(0).toProto().getProto3Optional();
    }

    private void addEnums(List<EnumDescriptor> enums, String scope) {
        for (EnumDescriptor enumType : enums) {
            add(enumType.getFullName(), enumType);
            for (EnumValueDescriptor value : enumType.getValues()) {
                add(scope.isEmpty() ? value.getName() : scope + "." + value.getName(), value);
            }
        }
    }

    private void addAll(List<? extends GenericDescriptor> elements) {
        for (GenericDescriptor element : elements) {
            add(element.getFullName(), element);
        }
    }

    private void add(String name, GenericDescriptor element) {
        FileDescriptor owner = packages.get(name);
        if (owner != null) {
            throw refused(element, "has the name of the package '" + name + "' of '"
                    + owner.getName() + "'");
        }
        GenericDescriptor other = symbols.putIfAbsent(name, element);
        if (other != null) {
            throw refused(element, "in '" + element.getFile().getName() + "' has the name '" + name
                    + "', which " + describe(other) + " in '" + other.getFile().getName()
                    + "' has already" + (element instanceof EnumValueDescriptor
                            || other instanceof EnumValueDescriptor
                                    ? "; an enum value belongs to the scope around its enum" : ""));
        }
    }
}
