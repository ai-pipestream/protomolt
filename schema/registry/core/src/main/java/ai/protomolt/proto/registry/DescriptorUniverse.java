package ai.protomolt.proto.registry;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.ExtensionRegistry;

import java.util.ArrayDeque;
import java.util.Collection;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * The files a rendered file is compiled with: the given ones and everything they import. A file
 * imported for its options only is no dependency of the linked descriptor, so it has to be among
 * the given ones.
 */
final class DescriptorUniverse {

    private final Map<String, FileDescriptor> files = new LinkedHashMap<>();
    private final ExtensionRegistry extensions = ExtensionRegistry.newInstance();

    DescriptorUniverse(Collection<FileDescriptor> given) {
        ArrayDeque<FileDescriptor> pending = new ArrayDeque<>(given);
        while (!pending.isEmpty()) {
            FileDescriptor file = pending.pop();
            if (files.putIfAbsent(file.getName(), file) == null) {
                file.getExtensions().forEach(this::register);
                file.getMessageTypes().forEach(this::registerExtensions);
                pending.addAll(file.getDependencies());
            }
        }
    }

    Collection<FileDescriptor> files() {
        return files.values();
    }

    /** Every extension of the files, to decode custom options with. */
    ExtensionRegistry extensions() {
        return extensions;
    }

    /**
     * The names of the files whose extensions {@code file} can use: itself, its imports of both
     * kinds, and what those import publicly.
     */
    Set<String> extensionFilesOf(FileDescriptor file) {
        Set<String> visible = new HashSet<>();
        visible.add(file.getName());
        ArrayDeque<String> pending =
                new ArrayDeque<>(BinaryDescriptorValidator.importsOf(file.toProto()));
        while (!pending.isEmpty()) {
            String name = pending.pop();
            if (visible.add(name) && files.containsKey(name)) {
                files.get(name).getPublicDependencies().forEach(next -> pending.add(next.getName()));
            }
        }
        return visible;
    }

    private void registerExtensions(Descriptor message) {
        message.getExtensions().forEach(this::register);
        message.getNestedTypes().forEach(this::registerExtensions);
    }

    /**
     * Adds {@code extension}; a message-typed one (such as {@code buf.validate.field}) needs a
     * default instance, without which {@link ExtensionRegistry#add(FieldDescriptor)} refuses it.
     */
    private void register(FieldDescriptor extension) {
        if (extension.getJavaType() == FieldDescriptor.JavaType.MESSAGE) {
            extensions.add(extension, DynamicMessage.getDefaultInstance(extension.getMessageType()));
        } else {
            extensions.add(extension);
        }
    }
}
