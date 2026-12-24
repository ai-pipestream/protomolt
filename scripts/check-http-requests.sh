#!/usr/bin/env bash
# Keep two traps of Java's HTTP client out of production Java sources (#1444):
#   - Its plain request builder. A request to an http URL then asks for an upgrade to HTTP/2, which
#     can lose the answer or the body of the request. HttpRequests.newBuilder(uri) in
#     surface/http/client does not ask.
#   - Its handlers for a whole answer. The timeout ends with the headers, so an answer that stops in
#     the middle holds the caller. HttpRequests.sendForString and sendForBytes end it.
#
# Reported in **/src/main/**/*.java, tracked or untracked, for the classes of java.net.http only:
#   - HttpRequest.newBuilder, and ofString and ofByteArray of BodyHandlers and BodySubscribers, also
#     with "::" and over several lines
#   - a static import of one of these methods, or of everything in one of these classes
#
# Not reported: comments, text in quotes, and other classes of the same name, such as a protobuf
# message HttpRequest that the file imports by name. (One from the package of the file itself is
# reported when the file also imports java.net.http.*, because the search sees one file at a time.)
# Answers that are read as a stream are not reported either: they may be slow on purpose. The search
# uses fixed strings, no patterns. It does not see reflection, nor requests of a library.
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
    # Appends the code of one line without comments and quoted text to "code", and notes for each
    # character the line it came from. Of the blanks only one between two words stays, so that
    # "return HttpRequest" does not become one name.
    function add(text, number,   i, c, two, n) {
      n = length(text)
      gap = 1
      for (i = 1; i <= n; i++) {
        c = substr(text, i, 1)
        two = substr(text, i, 2)
        if (comment) {
          if (two == "*/") { comment = 0; gap = 1; i++ }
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
        } else if (c == " " || c == "\t" || c == "\r") {
          gap = 1
        } else {
          if (gap && name_char(last) && name_char(c)) code = code " "
          code = code c
          from[length(code)] = number
          last = c
          gap = 0
        }
      }
    }
    # Whether the simple name of a class means the one in java.net.http here. As in Java, an import by
    # name wins over one of everything.
    function means(owner, name) {
      if (index(code, owner name ";")) return 1
      if (index(code, "." name ";")) return 0
      return index(code, owner "*;") || owner == "java.net.http." && module
    }
    # Reports each use of "wanted" that is not part of a longer name: always behind java.net.http,
    # without a package when "plain" is set, and never behind another package.
    function find(wanted, plain, instead,   start, at, before) {
      start = 1
      while ((at = index(substr(code, start), wanted)) > 0) {
        at += start - 1
        start = at + 1
        if (name_char(substr(code, at + length(wanted), 1)) && name_char(substr(wanted, length(wanted)))) continue
        before = at > 1 ? substr(code, at - 1, 1) : ""
        if (before == "." ? at > 14 && substr(code, at - 14, 14) == "java.net.http." : plain && !name_char(before)) {
          hit[from[at]] = instead
        }
      }
    }
    { line[NR] = $0; add($0, NR) }
    END {
      module = index(code, "import module java.net.http;") || index(code, "import module java.se;")

      instead = "HttpRequests.newBuilder, which asks for no upgrade to HTTP/2"
      plain = means("java.net.http.", "HttpRequest")
      find("HttpRequest.newBuilder", plain, instead)
      find("HttpRequest::newBuilder", plain, instead)
      find("HttpRequest.*", 0, instead)

      instead = "HttpRequests.sendForString or sendForBytes, which end an answer that stops"
      outer = means("java.net.http.", "HttpResponse")
      split("BodyHandlers BodySubscribers", owners, " ")
      split(".ofString ::ofString .ofByteArray ::ofByteArray .*", uses, " ")
      for (o = 1; o <= 2; o++) {
        plain = means("java.net.http.HttpResponse.", owners[o])
        for (u = 1; u <= 5; u++) {
          find("HttpResponse." owners[o] uses[u], outer, instead)
          find(owners[o] uses[u], plain, instead)
        }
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
    String k = "\"/*"; Object l = HttpRequest.newBuilder(uri);
    Object m = HttpRequest	.newBuilder(uri);
    Object n() { return HttpRequest.newBuilder(uri); }
    Object o() { return
HttpRequest.newBuilder(uri); }
    Object p() { return/**/HttpRequest.newBuilder(uri); }
}
EOF
  cat > "$dir/WholeAnswer.java" <<'EOF'
import java.net.http.HttpResponse; import java.net.http.HttpResponse.BodyHandlers;
import static java.net.http.HttpResponse.BodyHandlers.ofString;
import static java.net.http.HttpResponse.BodyHandlers.ofByteArray;
import static java.net.http.HttpResponse.BodyHandlers.*;
class WholeAnswer {
    Object a = client.send(request, HttpResponse.BodyHandlers.ofString());
    Object b = client.send(request, HttpResponse.BodyHandlers
            .ofByteArray());
    Object c = BodyHandlers.ofString(UTF_8);
    java.util.function.Supplier<Object> d = BodyHandlers::ofByteArray;
    java.util.function.Supplier<Object> e = HttpResponse.BodyHandlers::ofString;
    Object f = client.send(request, answer -> HttpResponse.BodySubscribers.ofString(UTF_8));
    Object g = java.net.http.HttpResponse.BodySubscribers.ofByteArray();
    Object h() { return BodyHandlers.ofString(); }
}
EOF
  hits="$(scan_file "$dir/Violation.java" | cut -d: -f1 | tr '\n' ' ')"
  expected='2 3 5 6 7 9 10 11 12 13 14 15 16 18 19 '
  if [[ "$hits" != "$expected" ]]; then
    echo "self-test FAIL: expected lines $expected, got: $hits" >&2
    return 1
  fi
  hits="$(scan_file "$dir/WholeAnswer.java" | cut -d: -f1 | tr '\n' ' ')"
  expected='2 3 4 6 7 9 10 11 12 13 14 '
  if [[ "$hits" != "$expected" ]]; then
    echo "self-test FAIL: expected whole answers in lines $expected, got: $hits" >&2
    return 1
  fi

  local everything
  for everything in 'java.net.http.*' 'module java.net.http' 'module java.se'; do
    cat > "$dir/Everything.java" <<EOF
import $everything;
import java.net.http.HttpResponse.*;
class Everything {
    Object a = HttpRequest.newBuilder(uri);
    Object b = HttpResponse.BodyHandlers.ofString();
    Object c = BodySubscribers.ofByteArray();
}
EOF
    hits="$(scan_file "$dir/Everything.java" | cut -d: -f1 | tr '\n' ' ')"
    if [[ "$hits" != '4 5 6 ' ]]; then
      echo "self-test FAIL: import $everything hid a request or an answer, got: $hits" >&2
      return 1
    fi
  done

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
    Object e = HttpRequest.BodyPublishers.noBody(); /* HttpRequest.newBuilder(uri)
        HttpRequest.newBuilder(uri) */
    Object f = client.send(a.build(), HttpResponse.BodyHandlers.ofInputStream());
    Object g = client.send(a.build(), BodyHandlers.discarding()); // BodyHandlers.ofString()
    Object h = client.send(a.build(), BodyHandlers.ofByteArrayConsumer(sink));
    java.util.function.Function<Object, Object> k = BodyHandlers::ofByteArrayConsumer;
    Object i = OtherBodyHandlers.ofString();
    Object j = HttpRequests.sendForString(client, a.build());
}
EOF
  cat > "$dir/Message.java" <<'EOF'
import com.google.logging.type.HttpRequest;
import java.net.http.*;
import java.net.http.HttpRequest.BodyPublishers;
class Message {
    Object a = HttpRequest.newBuilder();
    Object c = com.google.logging.type.HttpRequest.newBuilder();
    Object b = BodyHandlers.ofString();
}
EOF
  hits="$(scan_file "$dir/FalsePositive.java"; scan_file "$dir/Message.java")"
  if [[ -n "$hits" ]]; then
    echo 'self-test FAIL: reported without a plain request or a whole answer:' >&2
    echo "$hits" >&2
    return 1
  fi

  echo 'import module java.se; class Module { Object a = HttpRequest.newBuilder(uri); }' > "$dir/Module.java"
  hits="$(printf '%s\0' "$dir/FalsePositive.java" "$dir/WholeAnswer.java" "$dir/Module.java" "$dir/Message.java" \
    | check 2>&1)" && {
    echo 'self-test FAIL: files with a plain request and a whole answer passed' >&2
    return 1
  }
  if [[ "$(grep -c '^FAIL: ' <<< "$hits")" != 12 ]]; then
    echo 'self-test FAIL: expected 12 reports for two of four files, got:' >&2
    echo "$hits" >&2
    return 1
  fi
  if ! printf '%s\0' "$dir/FalsePositive.java" | check > /dev/null 2>&1; then
    echo 'self-test FAIL: a file without a whole answer did not pass' >&2
    return 1
  fi
  if check < /dev/null > /dev/null 2>&1; then
    echo 'self-test FAIL: a search without any file passed' >&2
    return 1
  fi
  echo 'HTTP request self-test OK'
}

# Production Java sources, each ended with a zero byte. A copy of the tree without git of its own has
# no list of its files, so there they are looked up. When such a copy lies inside another
# repository, git answers for that one, which may ignore the copy.
sources() {
  if [[ "$(git rev-parse --show-toplevel 2> /dev/null)" == "$(pwd -P)" ]]; then
    git ls-files --cached --others --exclude-standard -z -- ':(glob)**/src/main/**/*.java'
  else
    find * -name build -prune -o -path '*/src/main/*' -name '*.java' -type f -print0
  fi
}

# Searches the files that are named on standard input, each name ended with a zero byte.
check() {
  local status=0 searched=0 file hits line
  while IFS= read -r -d '' file; do
    searched=$((searched + 1))
    [[ -f "$file" && "$file" != "$ALLOWED" ]] || continue
    # Most files never name the package or its module; awk reads only the others.
    grep -qF -e 'java.net.http' -e 'java.se;' "$file" || continue
    hits="$(scan_file "$file")"
    if [[ -n "$hits" ]]; then
      while IFS= read -r line; do
        printf 'FAIL: %s:%s (protomolt-http-client, see #1444)\n' "$file" "$line" >&2
      done <<< "$hits"
      status=1
    fi
  done

  if (( searched == 0 )); then
    echo 'FAIL: found no production Java sources to search' >&2
    status=1
  fi
  if (( status == 0 )); then
    printf 'HTTP request check OK (%d files)\n' "$searched"
  fi
  return "$status"
}

self_test
if [[ "${1:-}" == "--self-test" ]]; then
  exit 0
fi
sources | check
