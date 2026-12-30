package ai.protomolt.proto.cli;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.grpc.policy.OutboundAllowedCidrs;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.service.ProtoMoltCatalog;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * The ProtoMolt command line. Every verb the servers expose over gRPC, REST, and MCP is here too,
 * JSON in and JSON out: {@code protomolt <verb> <json>} runs one, {@code protomolt list} names them
 * all, and {@code protomolt console} opens an interactive REPL over the same catalog. The dispatch
 * takes its streams and catalog as arguments so it is driven directly by tests; {@code main} only
 * wires the process streams, the exit code, and the outbound gRPC policy.
 *
 * <p>The gRPC verbs refuse loopback, private and other special-use addresses unless
 * {@code PROTOMOLT_GRPC_ALLOWED_CIDRS} allows a range, for example
 * {@code PROTOMOLT_GRPC_ALLOWED_CIDRS=127.0.0.0/8,::1/128 protomolt reflect ...} for a server
 * on this machine. There is no built-in range.</p>
 */
public final class ProtoMoltCli {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public static void main(String[] args) throws IOException {
        OutboundChannelPolicy outbound;
        try {
            outbound = OutboundAllowedCidrs.policyFromEnvironment();
        } catch (IllegalArgumentException e) {
            System.err.println(e.getMessage());
            System.exit(2);
            return;
        }
        ActionCatalog catalog = ProtoMoltCatalog.fullWithOutboundPolicy(
                ActionContext.create(), outbound);
        int code = run(args, System.in, System.out, System.err, catalog);
        if (code != 0) {
            System.exit(code);
        }
    }

    /**
     * Runs one invocation and returns a process exit code: 0 on success, 1 when a verb fails, 2 for
     * a usage error (unknown verb or unreadable input).
     */
    public static int run(String[] args, InputStream stdin, PrintStream out, PrintStream err,
                          ActionCatalog catalog) throws IOException {
        if (args.length == 0 || isHelp(args[0])) {
            usage(out, catalog);
            return 0;
        }
        String verb = args[0];
        switch (verb) {
            case "list" -> {
                if (args.length > 1) {
                    return usageError(err, catalog,
                            "Unexpected argument '" + args[1] + "': 'list' takes no arguments");
                }
                list(out, catalog);
                return 0;
            }
            case "console" -> {
                if (args.length > 1) {
                    return usageError(err, catalog,
                            "Unexpected argument '" + args[1] + "': 'console' takes no arguments");
                }
                return new Console(catalog, MAPPER).run(new BufferedReader(
                        new InputStreamReader(stdin, StandardCharsets.UTF_8)), out);
            }
            default -> {
                // fall through to verb dispatch
            }
        }
        if (!catalog.names().contains(verb)) {
            err.println("Unknown verb '" + verb + "'. Run 'protomolt list' to see them.");
            return 2;
        }
        LintOutput lint = verb.equals("lint-schema") ? new LintOutput() : null;
        ObjectNode input;
        try {
            input = readInput(args, stdin, lint);
        } catch (IllegalArgumentException e) {
            return usageError(err, catalog, e.getMessage());
        } catch (Exception e) {
            err.println("Could not read input: " + e.getMessage());
            return 2;
        }
        try {
            ObjectNode result = catalog.execute(verb, input);
            if (lint != null) {
                return lint.write(result, out, MAPPER);
            }
            out.println(MAPPER.writerWithDefaultPrettyPrinter().writeValueAsString(result));
            return 0;
        } catch (ActionException e) {
            err.println(e.code() + ": " + e.getMessage());
            return 1;
        } catch (Exception e) {
            err.println("internal-error: " + verb + " failed: " + e.getMessage());
            return 1;
        }
    }

    /**
     * Reads the verb input: an inline {@code --input}/positional JSON, {@code --input-file}, or
     * stdin. Exactly one input source may be given: an unrecognized option, a second input
     * source, or an extra positional argument is refused rather than silently ignored, so a
     * mistyped flag can never run the verb against stdin or the wrong payload.
     */
    private static ObjectNode readInput(String[] args, InputStream stdin, LintOutput lint) throws IOException {
        String json = null;
        for (int i = 1; i < args.length; i++) {
            if (lint != null && args[i].equals("--strict")) {
                lint.strict();
                continue;
            }
            if (lint != null && args[i].equals("--format")) {
                if (++i == args.length) {
                    throw new IllegalArgumentException("--format needs json, plain or terminal");
                }
                lint.format(args[i]);
                continue;
            }
            switch (args[i]) {
                case "-i", "--input" -> {
                    if (json != null) {
                        throw new IllegalArgumentException(
                                "Input is already given; " + args[i] + " would replace it. Give exactly one input");
                    }
                    if (i + 1 >= args.length) {
                        throw new IllegalArgumentException(args[i] + " needs a JSON value");
                    }
                    json = args[++i];
                }
                case "--input-file" -> {
                    if (json != null) {
                        throw new IllegalArgumentException(
                                "Input is already given; --input-file would replace it. Give exactly one input");
                    }
                    if (i + 1 >= args.length) {
                        throw new IllegalArgumentException(args[i] + " needs a path");
                    }
                    json = Files.readString(Path.of(args[++i]));
                }
                default -> {
                    if (args[i].startsWith("-")) {
                        throw new IllegalArgumentException("Unknown option '" + args[i]
                                + "'. Known options: --input <json>, --input-file <path>");
                    }
                    if (json != null) {
                        throw new IllegalArgumentException(
                                "Unexpected extra argument '" + args[i] + "': the input is already given");
                    }
                    json = args[i];
                }
            }
        }
        if (json == null) {
            json = new String(stdin.readAllBytes(), StandardCharsets.UTF_8);
        }
        return json.isBlank()
                ? MAPPER.createObjectNode()
                : CliJson.readObject(MAPPER, json);
    }

    /** A usage error: the refusal plus the usage text on stderr, exit code 2. */
    private static int usageError(PrintStream err, ActionCatalog catalog, String message) {
        err.println(message);
        usage(err, catalog);
        return 2;
    }

    private static void usage(PrintStream out, ActionCatalog catalog) {
        out.println("protomolt - the protobuf toolkit on the command line");
        out.println();
        out.println("Usage:");
        out.println("  protomolt <verb> [<json>|--input <json>|--input-file <path>]"
                + "   run a verb (JSON in and out; reads stdin if no input is given)");
        out.println("  protomolt lint-schema [--strict] [--format json|plain|terminal] [<json>|--input-file <path>]");
        out.println("  protomolt list"
                + "                                              list every verb");
        out.println("  protomolt console"
                + "                                           open an interactive console");
        out.println();
        out.println("gRPC verbs reach loopback, private and other special-use addresses only"
                + " inside " + OutboundAllowedCidrs.ENVIRONMENT_VARIABLE + ",");
        out.println("for example " + OutboundAllowedCidrs.ENVIRONMENT_VARIABLE
                + "=127.0.0.0/8,::1/128 for a server on this machine.");
        out.println();
        out.println("There are " + catalog.names().size()
                + " verbs; run 'protomolt list' to see them.");
    }

    private static void list(PrintStream out, ActionCatalog catalog) {
        catalog.list().forEach(entry -> out.printf("%-22s %s%n",
                entry.path("name").asText(), entry.path("description").asText()));
    }

    private static boolean isHelp(String arg) {
        return arg.equals("--help") || arg.equals("-h") || arg.equals("help");
    }

    private ProtoMoltCli() {
    }
}
