package ai.protomolt.proto.registry;

import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.EnumDescriptor;
import com.google.protobuf.Descriptors.EnumValueDescriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.Descriptors.GenericDescriptor;
import com.google.protobuf.Descriptors.MethodDescriptor;
import com.google.protobuf.Descriptors.OneofDescriptor;
import com.google.protobuf.Descriptors.ServiceDescriptor;

import java.util.List;

/**
 * The names protoc derives from declared names, and the naming styles it enforces from edition 2024
 * on. Each style check returns what is wrong with the name, or null when the name is fine.
 */
final class ProtocNames {

    private static final List<String> COLLIDING_PREFIXES = List.of("has_", "get_", "set_", "clear_");
    private static final String COLLIDING_SUFFIX = "_value";

    private ProtocNames() {
    }

    /** Names {@code element} as an error should, such as {@code field 'acme.Order.id'}. */
    static String describe(GenericDescriptor element) {
        String kind = switch (element) {
            case FileDescriptor file -> "file";
            case Descriptor message -> "message";
            case FieldDescriptor field -> "field";
            case OneofDescriptor oneof -> "oneof";
            case EnumDescriptor enumType -> "enum";
            case EnumValueDescriptor value -> "enum value";
            case ServiceDescriptor service -> "service";
            case MethodDescriptor method -> "method";
            default -> throw new IllegalStateException("unknown descriptor " + element.getClass());
        };
        return kind + " '" + element.getFullName() + "'";
    }

    /** The error for an {@code element} that breaks a rule of protoc. */
    static IllegalArgumentException refused(GenericDescriptor element, String why) {
        return new IllegalArgumentException(describe(element) + " " + why);
    }

    /** The JSON name a field has when it declares none. */
    static String jsonName(String fieldName) {
        return camel(fieldName, false);
    }

    /** The name of the message protoc generates for a {@code map} field. */
    static String mapEntryName(String fieldName) {
        return camel(fieldName, true) + "Entry";
    }

    private static String camel(String name, boolean firstUpper) {
        StringBuilder out = new StringBuilder(name.length());
        boolean upperNext = firstUpper;
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if (c == '_') {
                upperNext = true;
            } else {
                out.append(upperNext ? upper(c) : c);
                upperNext = false;
            }
        }
        return out.toString();
    }

    /**
     * The label a code generator may give an enum value: the enum's own name is dropped from its
     * front, and case and underscores no longer tell two values apart.
     */
    static String enumLabel(String enumName, String valueName) {
        String kept = withoutEnumPrefix(enumName, valueName);
        StringBuilder out = new StringBuilder(kept.length());
        boolean upperNext = true;
        for (int i = 0; i < kept.length(); i++) {
            char c = kept.charAt(i);
            if (c == '_') {
                upperNext = true;
            } else {
                out.append(upperNext ? upper(c) : lower(c));
                upperNext = false;
            }
        }
        return out.toString();
    }

    private static String withoutEnumPrefix(String enumName, String valueName) {
        int at = 0;
        for (int i = 0; i < enumName.length(); i++) {
            if (enumName.charAt(i) == '_') {
                continue;
            }
            at = skipUnderscores(valueName, at);
            if (at == valueName.length() || lower(valueName.charAt(at)) != lower(enumName.charAt(i))) {
                return valueName;
            }
            at++;
        }
        at = skipUnderscores(valueName, at);
        return at == valueName.length() ? valueName : valueName.substring(at);
    }

    private static int skipUnderscores(String value, int from) {
        int at = from;
        while (at < value.length() && value.charAt(at) == '_') {
            at++;
        }
        return at;
    }

    /** Messages, enums, services and methods. */
    static String titleCaseFault(String name) {
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if (!isUpper(c) && !isLower(c) && !isDigit(c)) {
                return "is not TitleCase";
            }
        }
        return isUpper(name.charAt(0)) ? null : "does not begin with a capital letter";
    }

    /** Packages, fields and oneofs. */
    static String lowerSnakeCaseFault(String name) {
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if (!isLower(c) && !isDigit(c) && c != '_' && c != '.') {
                return "is not lower_snake_case";
            }
        }
        return isLower(name.charAt(0)) ? underscoreFault(name) : "does not begin with a lower case letter";
    }

    /** Enum values. */
    static String upperSnakeCaseFault(String name) {
        for (int i = 0; i < name.length(); i++) {
            char c = name.charAt(i);
            if (!isUpper(c) && !isDigit(c) && c != '_') {
                return "is not UPPER_SNAKE_CASE";
            }
        }
        return isUpper(name.charAt(0)) ? underscoreFault(name) : "does not begin with an upper case letter";
    }

    private static String underscoreFault(String name) {
        boolean bad = name.charAt(name.length() - 1) == '_';
        for (int i = 1; i < name.length() && !bad; i++) {
            bad = name.charAt(i - 1) == '_' && !isUpper(name.charAt(i)) && !isLower(name.charAt(i));
        }
        return bad ? "has an underscore that no letter follows" : null;
    }

    /** Fields and oneofs from edition 2026 on, whose accessors could collide with another field's. */
    static String collisionFault(String name, Descriptor message) {
        if ("descriptor".equals(name)) {
            return "collides with the generated descriptor accessor";
        }
        for (String prefix : COLLIDING_PREFIXES) {
            if (name.startsWith(prefix) && declares(message, name.substring(prefix.length()))) {
                return "collides with an accessor of '" + name.substring(prefix.length()) + "'";
            }
        }
        if (name.endsWith(COLLIDING_SUFFIX)) {
            String other = name.substring(0, name.length() - COLLIDING_SUFFIX.length());
            if (declares(message, other)) {
                return "collides with an accessor of '" + other + "'";
            }
        }
        return null;
    }

    private static boolean declares(Descriptor message, String name) {
        if (message.findFieldByName(name) != null) {
            return true;
        }
        for (OneofDescriptor oneof : message.getOneofs()) {
            if (oneof.getName().equals(name)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isUpper(char c) {
        return c >= 'A' && c <= 'Z';
    }

    private static boolean isLower(char c) {
        return c >= 'a' && c <= 'z';
    }

    private static boolean isDigit(char c) {
        return c >= '0' && c <= '9';
    }

    private static char upper(char c) {
        return isLower(c) ? (char) (c - 'a' + 'A') : c;
    }

    private static char lower(char c) {
        return isUpper(c) ? (char) (c - 'A' + 'a') : c;
    }
}
