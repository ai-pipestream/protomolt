package ai.protomolt.proto.meta;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.function.Predicate;

/**
 * Counts nonblank meta.v1 descriptions on declarations owned by a single schema file.
 * A map contributes its declared field once. Referenced types are counted where declared.
 *
 * @param messages number of declared messages
 * @param documentedMessages messages with descriptions
 * @param fields number of declared message fields
 * @param documentedFields fields with descriptions
 * @param enumValues number of named enum values, including aliases
 * @param documentedEnumValues enum values with descriptions
 */
public record DocumentationCoverage(int messages, int documentedMessages,
                                    int fields, int documentedFields,
                                    int enumValues, int documentedEnumValues) {

    /** Returns the number of declarations eligible for a description. */
    public int total() {
        return messages + fields + enumValues;
    }

    /** Returns the number of declarations with a nonblank description. */
    public int documented() {
        return documentedMessages + documentedFields + documentedEnumValues;
    }

    /**
     * Measures declaration coverage without following imports or counting synthetic map entries.
     *
     * @param file schema file to inspect
     * @return separate totals for messages, fields and enum values
     */
    public static DocumentationCoverage measure(FileDescriptor file) {
        return measure(file, option -> true);
    }

    /**
     * Measures coverage in a schema that may assign these extension numbers to other options.
     *
     * @param file schema file to inspect
     * @param declared checks each metadata extension against the active schema's declarations
     * @return declaration counts with credit only for descriptions from declared metadata options
     */
    public static DocumentationCoverage measure(FileDescriptor file, Predicate<FieldDescriptor> declared) {
        boolean messageOption = declared.test(MetadataProto.message.getDescriptor());
        boolean fieldOption = declared.test(MetadataProto.field.getDescriptor());
        boolean enumOption = declared.test(DocumentationProto.enumValue.getDescriptor());
        var pending = new ArrayDeque<Descriptor>(file.getMessageTypes());
        var enums = new ArrayList<EnumDescriptor>(file.getEnumTypes());
        int messages = 0;
        int documentedMessages = 0;
        int fields = 0;
        int documentedFields = 0;
        while (!pending.isEmpty()) {
            var message = pending.removeFirst();
            if (message.getOptions().getMapEntry()) {
                continue;
            }
            messages++;
            if (messageOption && DescriptorMetadata.message(message)
                    .filter(meta -> !meta.getDescription().isBlank()).isPresent()) {
                documentedMessages++;
            }
            pending.addAll(message.getNestedTypes());
            enums.addAll(message.getEnumTypes());
            for (var field : message.getFields()) {
                fields++;
                if (fieldOption && DescriptorMetadata.field(field)
                        .filter(meta -> !meta.getDescription().isBlank()).isPresent()) {
                    documentedFields++;
                }
            }
        }
        int values = 0;
        int documentedValues = 0;
        for (var type : enums) {
            for (var value : type.getValues()) {
                values++;
                if (enumOption && DescriptorMetadata.enumValue(value)
                        .filter(meta -> !meta.getDescription().isBlank()).isPresent()) {
                    documentedValues++;
                }
            }
        }
        return new DocumentationCoverage(messages, documentedMessages, fields, documentedFields, values, documentedValues);
    }
}
