#!/usr/bin/env bash
# Keep two traps of Java's HTTP client out of production Java sources (#1444):
#   - Its plain request builder. A request to an http URL then asks for an upgrade to HTTP/2, which
#     can lose the answer or the body of the request. HttpRequests.newBuilder(uri) in
#     surface/http/client does not ask.
#   - Its handlers for a whole answer. The timeout ends with the headers, so an answer that stops in
#     the middle holds the caller. HttpRequests.sendForString and sendForBytes end it.
#
# Reported in **/src/main/**/*.java, tracked or untracked, for the classes of java.net.http only:
#   - HttpRequest.newBuilder, BodyHandlers.ofString and BodyHandlers.ofByteArray, also with "::" and
#     over several lines
#   - a static import of one of these methods, or of everything in one of the two classes
#
# Not reported: comments, text in quotes, and other classes of the same name, such as a
# protobuf message HttpRequest, because the file must name the one in java.net.http. Answers that
# are read as a stream are not reported either: they may be slow on purpose. The search uses fixed
# strings, no patterns. It does not see reflection, nor requests of a library.
#
# Every run first tests itself on code with and without such requests, so that an awk that
# behaves differently cannot let everything pass. --self-test does only that.
set -euo pipefail
cd "$(dirname "$0")/.."

# The class that has both.
ALLOWED='surface/http/client/src/main/java/ai/protomolt/proto/http/client/HttpRequests.java'

# Prints "line: what to use instead: text" for every place in one file that uses one of the two.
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
    function find(wanted, instead,   start, at) {
      start = 1
      while ((at = index(substr(code, start), wanted)) > 0) {
        at += start - 1
        if (!name_char(at > 1 ? substr(code, at - 1, 1) : "")) hit[from[at]] = instead
        start = at + 1
      }
    }
    { line[NR] = $0; add($0, NR) }
    END {
      every = index(code, "java.net.http.*")
      if (every || index(code, "java.net.http.HttpRequest")) {
        instead = "HttpRequests.newBuilder, which asks for no upgrade to HTTP/2"
        find("HttpRequest.newBuilder", instead)
        find("HttpRequest::newBuilder", instead)
        find("HttpRequest.*", instead)
      }
      if (every || index(code, "java.net.http.HttpResponse")) {
        instead = "HttpRequests.sendForString or sendForBytes, which end an answer that stops"
        find("BodyHandlers.ofString", instead)
        find("BodyHandlers::ofString", instead)
        # Not ofByteArrayConsumer, which gets each part as it comes.
        find("BodyHandlers.ofByteArray(", instead)
        find("BodyHandlers.ofByteArray;", instead)
        find("BodyHandlers::ofByteArray", instead)
        find("BodyHandlers.*", instead)
      }
      for (i = 1; i <= NR; i++) if (i in hit) print i ": use " hit[i] ": " line[i]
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
  cat > "$dir/WholeAnswer.java" <<'EOF'
import java.net.http.HttpResponse;
import static java.net.http.HttpResponse.BodyHandlers.ofString;
import static java.net.http.HttpResponse.BodyHandlers.ofByteArray;
import static java.net.http.HttpResponse.BodyHandlers.*;
class WholeAnswer {
    Object a = client.send(request, HttpResponse.BodyHandlers.ofString());
    Object b = client.send(request, HttpResponse.BodyHandlers
            .ofByteArray());
    Object c = BodyHandlers.ofString(UTF_8);
    java.util.function.Supplier<Object> d = BodyHandlers::ofByteArray;
}
EOF
  hits="$(scan_file "$dir/Violation.java" | cut -d: -f1 | tr '\n' ' ')"
  expected='2 3 5 6 7 9 10 11 12 13 '
  if [[ "$hits" != "$expected" ]]; then
    echo "self-test FAIL: expected lines $expected, got: $hits" >&2
    return 1
  fi
  hits="$(scan_file "$dir/WholeAnswer.java" | cut -d: -f1 | tr '\n' ' ')"
  expected='2 3 4 6 7 9 10 '
  if [[ "$hits" != "$expected" ]]; then
    echo "self-test FAIL: expected whole answers in lines $expected, got: $hits" >&2
    return 1
  fi

  cat > "$dir/Wildcard.java" <<'EOF'
import java.net.http.*;
class Wildcard {
    Object a = HttpRequest.newBuilder(uri);
    Object b = HttpResponse.BodyHandlers.ofString();
}
EOF
  hits="$(scan_file "$dir/Wildcard.java" | cut -d: -f1 | tr '\n' ' ')"
  if [[ "$hits" != '3 4 ' ]]; then
    echo "self-test FAIL: a wildcard import hid a request or an answer, got: $hits" >&2
    return 1
  fi

  cat > "$dir/FalsePositive.java" <<'EOF'
import ai.protomolt.proto.http.client.HttpRequests;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
/**
 * Not {@code HttpRequest.newBuilder(uri)}, nor {@code BodyHandlers.ofString()}.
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
    Object f = client.send(a.build(), HttpResponse.BodyHandlers.ofInputStream());
    Object g = client.send(a.build(), BodyHandlers.discarding()); // BodyHandlers.ofString()
    Object h = client.send(a.build(), BodyHandlers.ofByteArrayConsumer(sink));
    Object i = OtherBodyHandlers.ofString();
    Object j = HttpRequests.sendForString(client, a.build());
}
EOF
  cat > "$dir/Message.java" <<'EOF'
import com.google.logging.type.HttpRequest;
import java.net.http.HttpClient;
class Message {
    Object a = HttpRequest.newBuilder();
    Object b = BodyHandlers.ofString();
}
EOF
  hits="$(scan_file "$dir/FalsePositive.java"; scan_file "$dir/Message.java")"
  if [[ -n "$hits" ]]; then
    echo 'self-test FAIL: reported without a plain request or a whole answer:' >&2
    echo "$hits" >&2
    return 1
  fi
  echo 'HTTP request self-test OK'
}

self_test
if [[ "${1:-}" == "--self-test" ]]; then
  exit 0
fi

# Production Java sources, each ended with a zero byte. A copy of the tree without git, such as a
# source archive, has no list of its files, so there they are looked up.
sources() {
  if git rev-parse --is-inside-work-tree > /dev/null 2>&1; then
    git ls-files --cached --others --exclude-standard -z -- ':(glob)**/src/main/**/*.java'
  else
    find * -name build -prune -o -path '*/src/main/*' -name '*.java' -type f -print0
  fi
}

status=0
searched=0
while IFS= read -r -d '' file; do
  searched=$((searched + 1))
  [[ -f "$file" && "$file" != "$ALLOWED" ]] || continue
  # Most files never name the package; awk reads only the others.
  grep -qF 'java.net.http' "$file" || continue
  hits="$(scan_file "$file")"
  if [[ -n "$hits" ]]; then
    while IFS= read -r line; do
      printf 'FAIL: %s:%s (protomolt-http-client, see #1444)\n' "$file" "$line" >&2
    done <<< "$hits"
    status=1
  fi
done < <(sources)

if (( searched == 0 )); then
  echo 'FAIL: found no production Java sources to search' >&2
  status=1
fi
if (( status == 0 )); then
  printf 'HTTP request check OK (%d files)\n' "$searched"
fi
exit "$status"
