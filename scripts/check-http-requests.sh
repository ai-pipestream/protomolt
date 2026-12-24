#!/usr/bin/env bash
# Keep the plain request builder of Java's HTTP client out of production Java sources (#1444).
# Its requests to an http URL ask for an upgrade to HTTP/2, which can lose the answer or the
# body of the request. HttpRequests.newBuilder(uri) in surface/http/client does not.
#
# Reported in **/src/main/**/*.java, tracked or untracked, for java.net.http.HttpRequest only:
#   - HttpRequest.newBuilder and HttpRequest::newBuilder, also over several lines
#   - a static import of newBuilder, or of everything in HttpRequest
#
# Not reported: comments, text in quotes, and other classes of the same name, such as a
# protobuf message HttpRequest, because the file must name the one in java.net.http. The search
# uses fixed strings, no patterns. It does not see reflection, nor requests of a library.
#
# Every run first tests itself on code with and without such requests, so that an awk that
# behaves differently cannot let everything pass. --self-test does only that.
set -euo pipefail
cd "$(dirname "$0")/.."

# The builder itself.
ALLOWED='surface/http/client/src/main/java/ai/protomolt/proto/http/client/HttpRequests.java'

# Prints "line: text" for every place in one file that starts a plain request.
scan_file() {
  awk '
    function name_char(c) {
      return c != "" && index("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_$", c) > 0
    }
    # Appends the code of one line without blanks, comments and quoted text to "code", and
    # notes for each character the line it came from.
    function add(text, number,   i, c, two, n) {
      n = length(text)
      for (i = 1; i <= n; i++) {
        c = substr(text, i, 1)
        two = substr(text, i, 2)
        if (comment) {
          if (two == "*/") { comment = 0; i++ }
        } else if (block) {
          if (c == "\\") i++
          else if (substr(text, i, 3) == "\"\"\"") { block = 0; i += 2 }
        } else if (two == "//") {
          return
        } else if (two == "/*") {
          comment = 1; i++
        } else if (substr(text, i, 3) == "\"\"\"") {
          block = 1; i += 2
        } else if (c == "\"" || c == "\047") {
          for (i++; i <= n && substr(text, i, 1) != c; i++) if (substr(text, i, 1) == "\\") i++
        } else if (c != " " && c != "\t" && c != "\r") {
          code = code c
          from[length(code)] = number
        }
      }
    }
    # Reports each use of "wanted" that is not the end of a longer class name.
    function find(wanted,   start, at) {
      start = 1
      while ((at = index(substr(code, start), wanted)) > 0) {
        at += start - 1
        if (!name_char(at > 1 ? substr(code, at - 1, 1) : "")) hit[from[at]] = 1
        start = at + 1
      }
    }
    { line[NR] = $0; add($0, NR) }
    END {
      if (index(code, "java.net.http.HttpRequest") == 0 && index(code, "java.net.http.*") == 0) exit
      find("HttpRequest.newBuilder")
      find("HttpRequest::newBuilder")
      find("HttpRequest.*")
      for (i = 1; i <= NR; i++) if (i in hit) print i ": " line[i]
    }' "$1"
}

self_test() {
  local dir hits expected
  dir="$(mktemp -d)"
  # shellcheck disable=SC2064  # expand now: dir is function-local, gone at exit time
  trap "rm -rf '$dir'" EXIT

  cat > "$dir/Violation.java" <<'EOF'
import java.net.http.HttpRequest;
import static java.net.http.HttpRequest.newBuilder;
import static java.net.http.HttpRequest.*;
class Violation {
    Object a = HttpRequest.newBuilder(uri);
    Object b = HttpRequest . newBuilder ().uri(uri);
    Object c = HttpRequest
            .newBuilder(uri);
    java.util.function.Function<java.net.URI, Object> d = HttpRequest::newBuilder;
    Object e = java.net.http.HttpRequest.newBuilder(uri);
    /* a comment */ Object f = HttpRequest.newBuilder(uri); // and another
    String g = "/*"; Object h = HttpRequest.newBuilder(uri);
    char i = '"'; Object j = HttpRequest.newBuilder(uri);
}
EOF
  hits="$(scan_file "$dir/Violation.java" | cut -d: -f1 | tr '\n' ' ')"
  expected='2 3 5 6 7 9 10 11 12 13 '
  if [[ "$hits" != "$expected" ]]; then
    echo "self-test FAIL: expected lines $expected, got: $hits" >&2
    return 1
  fi

  cat > "$dir/Wildcard.java" <<'EOF'
import java.net.http.*;
class Wildcard {
    Object a = HttpRequest.newBuilder(uri);
}
EOF
  hits="$(scan_file "$dir/Wildcard.java")"
  if [[ -z "$hits" ]]; then
    echo 'self-test FAIL: a wildcard import hid a plain request' >&2
    return 1
  fi

  cat > "$dir/FalsePositive.java" <<'EOF'
import ai.protomolt.proto.http.client.HttpRequests;
import java.net.http.HttpRequest;
/**
 * Not {@code HttpRequest.newBuilder(uri)}.
 */
class FalsePositive {
    // HttpRequest.newBuilder(uri) asks for an upgrade
    HttpRequest.Builder a = HttpRequests.newBuilder(uri); // HttpRequest.newBuilder(uri)
    Object b = AcquireHttpRequest.newBuilder();
    String c = "HttpRequest.newBuilder(uri)";
    String d = """
            HttpRequest.newBuilder(uri) \""" HttpRequest.newBuilder(uri)
            """;
    Object e = HttpRequest.BodyPublishers.noBody(); /* HttpRequest.newBuilder
        HttpRequest.newBuilder(uri) */
}
EOF
  cat > "$dir/Message.java" <<'EOF'
import com.google.logging.type.HttpRequest;
import java.net.http.HttpClient;
class Message {
    Object a = HttpRequest.newBuilder();
}
EOF
  hits="$(scan_file "$dir/FalsePositive.java"; scan_file "$dir/Message.java")"
  if [[ -n "$hits" ]]; then
    echo 'self-test FAIL: reported without a plain request:' >&2
    echo "$hits" >&2
    return 1
  fi
  echo 'HTTP request self-test OK'
}

self_test
if [[ "${1:-}" == "--self-test" ]]; then
  exit 0
fi

status=0
while IFS= read -r -d '' file; do
  [[ -f "$file" && "$file" != "$ALLOWED" ]] || continue
  # Most files never name the package; awk reads only the others.
  grep -qF 'java.net.http' "$file" || continue
  hits="$(scan_file "$file")"
  if [[ -n "$hits" ]]; then
    while IFS= read -r line; do
      printf 'FAIL: %s:%s starts a request that asks for HTTP/2 on an http URL; use HttpRequests.newBuilder(uri) of protomolt-http-client (see #1444)\n' \
        "$file" "$line" >&2
    done <<< "$hits"
    status=1
  fi
done < <(git ls-files --cached --others --exclude-standard -z -- ':(glob)**/src/main/**/*.java')

if (( status == 0 )); then
  printf 'HTTP request check OK\n'
fi
exit "$status"
