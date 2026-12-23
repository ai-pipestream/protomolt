package ai.protomolt.proto.sources;

import com.google.protobuf.ByteString;

import java.nio.charset.StandardCharsets;

/**
 * Source text with one character for each byte of its UTF-8 form.
 *
 * <p>Wire reads an escape such as {@code "\351"} as the character with that number, so in a
 * literal it cannot be told from the character itself, which stands for two bytes. In this form
 * both are what protoc reads: every character of a literal is one byte.</p>
 */
final class ByteChars {

    private ByteChars() {
    }

    /** {@code content} with one character for each byte. */
    static String of(String content) {
        return new String(content.getBytes(StandardCharsets.UTF_8), StandardCharsets.ISO_8859_1);
    }

    /** The bytes of a literal that Wire read from such text. */
    static ByteString bytes(String literal) {
        return ByteString.copyFrom(literal, StandardCharsets.ISO_8859_1);
    }

    /** The text of a literal that Wire read from such text. */
    static String text(String literal, String context) throws OptionEncodingException {
        ByteString bytes = bytes(literal);
        if (!bytes.isValidUtf8()) {
            throw new OptionEncodingException(context + ": the text is not valid UTF-8");
        }
        return bytes.toStringUtf8();
    }
}
