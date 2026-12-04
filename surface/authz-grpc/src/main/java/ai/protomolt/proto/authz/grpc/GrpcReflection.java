package ai.protomolt.proto.authz.grpc;

import io.grpc.DecompressorRegistry;
import io.grpc.ServerBuilder;
import io.grpc.ServerCall;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;

/** Reflective access to gRPC builder, call, and deframer internals. */
final class GrpcReflection {

    private static final int MAX_CALL_UNWRAP_DEPTH = 16;

    private GrpcReflection() {
    }

    static DecompressorRegistry decompressorRegistryOf(ServerBuilder<?> builder) {
        try {
            Object current = builder;
            for (int depth = 0; current != null && depth < MAX_CALL_UNWRAP_DEPTH; depth++) {
                Field registryField = findField(current.getClass(), "decompressorRegistry");
                if (registryField != null
                        && DecompressorRegistry.class.isAssignableFrom(registryField.getType())) {
                    registryField.setAccessible(true);
                    Object value = registryField.get(current);
                    if (value instanceof DecompressorRegistry registry) {
                        return registry;
                    }
                }
                current = unwrapServerBuilder(current);
            }
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(
                    "Failed to inspect gRPC ServerBuilder decompressorRegistry", e);
        }
        // Installing the defaults here would drop the builder's own codecs without a word.
        throw new IllegalStateException("Cannot read the decompressor registry of "
                + builder.getClass().getName()
                + "; pass it to configure(ServerBuilder, DecompressorRegistry)");
    }

    private static Object unwrapServerBuilder(Object current)
            throws ReflectiveOperationException {
        Method delegateMethod = findNoArgMethod(current.getClass(), "delegate");
        if (delegateMethod != null) {
            delegateMethod.setAccessible(true);
            Object next = delegateMethod.invoke(current);
            if (next instanceof ServerBuilder<?> && next != current) {
                return next;
            }
        }
        for (Class<?> cursor = current.getClass();
                cursor != null && cursor != ServerBuilder.class && cursor != Object.class;
                cursor = cursor.getSuperclass()) {
            for (Field field : cursor.getDeclaredFields()) {
                if (Modifier.isStatic(field.getModifiers())) {
                    continue;
                }
                field.setAccessible(true);
                Object value = field.get(current);
                if (value instanceof ServerBuilder<?> && value != current) {
                    return value;
                }
            }
        }
        return null;
    }

    static boolean hasDeframerListenerHook(ServerCall<?, ?> call) {
        Object deframer = rawDeframerOf(call);
        if (deframer == null) {
            return false;
        }
        Field listenerField = findField(deframer.getClass(), "listener");
        if (listenerField == null) {
            return false;
        }
        try {
            listenerField.setAccessible(true);
            Object current = listenerField.get(deframer);
            return current != null
                    && Proxy.isProxyClass(current.getClass())
                    && Proxy.getInvocationHandler(current)
                            instanceof ScopeServerInterceptor.DeframerListenerHandler;
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Failed to inspect gRPC MessageDeframer listener", e);
        }
    }

    static Object rawDeframerOf(ServerCall<?, ?> call) {
        try {
            Object current = call;
            int depth = 0;
            while (current != null && !"io.grpc.internal.ServerCallImpl".equals(
                    current.getClass().getName())) {
                if (depth++ >= MAX_CALL_UNWRAP_DEPTH) {
                    return null;
                }
                current = unwrapServerCall(current);
            }
            if (current == null) {
                return null;
            }
            Field streamField = findField(current.getClass(), "stream");
            if (streamField == null) {
                return null;
            }
            streamField.setAccessible(true);
            Object stream = streamField.get(current);
            if (stream == null) {
                return null;
            }
            Method transportStateMethod = findNoArgMethod(stream.getClass(), "transportState");
            if (transportStateMethod == null) {
                return null;
            }
            transportStateMethod.setAccessible(true);
            Object transportState = transportStateMethod.invoke(stream);
            if (transportState == null) {
                return null;
            }
            Field rawDeframerField = findField(transportState.getClass(), "rawDeframer");
            if (rawDeframerField == null) {
                return null;
            }
            rawDeframerField.setAccessible(true);
            return rawDeframerField.get(transportState);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("Failed to access gRPC MessageDeframer", e);
        }
    }

    private static ServerCall<?, ?> unwrapServerCall(Object current)
            throws ReflectiveOperationException {
        Method delegateMethod = findNoArgMethod(current.getClass(), "delegate");
        if (delegateMethod != null) {
            delegateMethod.setAccessible(true);
            Object next = delegateMethod.invoke(current);
            if (next instanceof ServerCall<?, ?> nextCall && nextCall != current) {
                return nextCall;
            }
        }
        for (Class<?> cursor = current.getClass();
                cursor != null && cursor != ServerCall.class && cursor != Object.class;
                cursor = cursor.getSuperclass()) {
            for (Field field : cursor.getDeclaredFields()) {
                if (Modifier.isStatic(field.getModifiers())) {
                    continue;
                }
                field.setAccessible(true);
                Object value = field.get(current);
                if (value instanceof ServerCall<?, ?> nextCall && nextCall != current) {
                    return nextCall;
                }
            }
        }
        return null;
    }

    static Method findNoArgMethod(Class<?> type, String name) {
        for (Class<?> cursor = type; cursor != null; cursor = cursor.getSuperclass()) {
            for (Method method : cursor.getDeclaredMethods()) {
                if (method.getName().equals(name) && method.getParameterCount() == 0) {
                    return method;
                }
            }
        }
        return null;
    }

    static Field findField(Class<?> type, String name) {
        for (Class<?> cursor = type; cursor != null; cursor = cursor.getSuperclass()) {
            for (Field field : cursor.getDeclaredFields()) {
                if (field.getName().equals(name)) {
                    return field;
                }
            }
        }
        return null;
    }

    static Object invokeTarget(Method method, Object target, Object[] args)
            throws Throwable {
        try {
            return method.invoke(target, args);
        } catch (InvocationTargetException e) {
            throw e.getTargetException();
        }
    }
}
