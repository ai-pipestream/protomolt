package ai.protomolt.proto.cli;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.io.PrintStream;
import java.util.Set;

/** Shell presentation and exit policy for the catalog's typed lint report. */
final class LintOutput {
    private String format;
    private boolean strict;

    void strict() {
        if (strict) {
            throw new IllegalArgumentException("Duplicate --strict");
        }
        strict = true;
    }

    void format(String value) {
        if (format != null || !Set.of("json", "plain", "terminal").contains(value)) {
            throw new IllegalArgumentException("Supply --format once with json, plain or terminal");
        }
        format = value;
    }

    int write(ObjectNode report, PrintStream out, ObjectMapper mapper) throws IOException {
        var issues = report.required("issues");
        boolean json = format == null || format.equals("json");
        boolean failed = false;
        for (JsonNode issue : issues) {
            String severity = issue.required("severity").asText();
            failed |= strict || !severity.equals("LINT_SEVERITY_WARNING");
            if (!json) {
                String label = severity.substring("LINT_SEVERITY_".length());
                String location = printable(issue, "file") + ":" + printable(issue, "path");
                String rule = printable(issue, "ruleId");
                String message = printable(issue, "message");
                if (format.equals("plain")) {
                    out.printf("%s %s %s %s%n", location, label, rule, message);
                } else {
                    out.printf("%s  %s  %s%n  %s%n", label, rule, location, message);
                }
            }
        }
        if (json) {
            out.println(mapper.writerWithDefaultPrettyPrinter().writeValueAsString(report));
        } else if (format.equals("terminal")) {
            out.printf("Findings: %d%n", issues.size());
        }
        return failed ? 1 : 0;
    }

    // File names and compiler diagnostics can contain terminal controls or line breaks.
    private static String printable(JsonNode issue, String field) {
        var text = new StringBuilder();
        issue.required(field).asText().codePoints().forEach(c -> text.appendCodePoint(
                Character.isISOControl(c) || c == 0x2028 || c == 0x2029 ? ' ' : c));
        return text.toString();
    }
}
