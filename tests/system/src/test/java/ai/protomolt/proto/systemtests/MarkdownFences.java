package ai.protomolt.proto.systemtests;

/**
 * Follows fenced code blocks through a markdown page, one line at a time. A block opens with
 * three or more backticks or tildes and closes on a bare run of the same character at least as
 * long, so a fence shown inside a longer fence is content.
 */
final class MarkdownFences {

    private static final int MIN_FENCE = 3;
    private static final int MAX_INDENT = 3;

    private char open;
    private int openLength;
    private String info = "";

    /** Reads the next line; true when it is a fence or lies inside a fenced block. */
    boolean isCode(String line) {
        String text = line.trim();
        int run = 0;
        while (run < text.length() && text.charAt(run) == text.charAt(0)) {
            run++;
        }
        boolean fence = run >= MIN_FENCE && (text.charAt(0) == '`' || text.charAt(0) == '~');
        if (openLength > 0) {
            if (fence && run == text.length() && text.charAt(0) == open && run >= openLength) {
                openLength = 0;
            }
            return true;
        }
        if (!fence || text.charAt(0) == '`' && text.indexOf('`', run) >= 0) {
            return false;
        }
        open = text.charAt(0);
        openLength = run;
        info = text.substring(run).trim();
        return true;
    }

    /** Whether the line last read left a block open. */
    boolean isOpen() {
        return openLength > 0;
    }

    /** The info string of the block opened last, such as {@code json}. */
    String info() {
        return info;
    }

    /** How many leading spaces a heading may have before the line is an indented code block. */
    static int maxIndent() {
        return MAX_INDENT;
    }
}
