package ai.protomolt.proto.mapper;

import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.helpers.AnyHandler;
import com.google.protobuf.Message;
import com.google.protobuf.MessageOrBuilder;

import java.util.List;

/**
 * Maps fields between protobuf messages using text rules or path accessors.
 */
public interface ProtoFieldMapper {

    DescriptorRegistry getDescriptorRegistry();

    AnyHandler getAnyHandler();

    /**
     * Reads the value at {@code path}. Unsigned fields come back as their exact number rather
     * than protobuf-java's two's-complement storage: {@code uint32}/{@code fixed32} as a
     * {@link Long}, {@code uint64}/{@code fixed64} as a {@link Long} below 2^63 and a
     * {@link java.math.BigInteger} from 2^63 up. Repeated unsigned fields return a list of those.
     */
    Object getValue(MessageOrBuilder source, String path) throws MappingException;

    /**
     * As {@link #getValue(MessageOrBuilder, String)}, but when {@code includeDefaults} is
     * {@code true} a proto3 implicit-presence leaf field at its default value
     * ({@code false} / {@code 0} / {@code ""}) is returned as that default instead of
     * {@code null}. Fields with explicit presence (optional, message, oneof members) still
     * return {@code null} when unset.
     */
    default Object getValue(MessageOrBuilder source, String path, boolean includeDefaults)
            throws MappingException {
        return getValue(source, path);
    }

    void setValue(Message.Builder targetBuilder, String path, Object value) throws MappingException;

    void appendValue(Message.Builder targetBuilder, String path, Object value) throws MappingException;

    void clearField(Message.Builder targetBuilder, String path) throws MappingException;

    void mapInPlace(Message.Builder builder, List<String> rules) throws MappingException;

    void map(Message source, Message.Builder targetBuilder, List<String> rules) throws MappingException;
}
