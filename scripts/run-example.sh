#!/usr/bin/env bash

set -euo pipefail
shopt -s nullglob

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CACHE_DIR="${HOME}/.gradle/caches/modules-2/files-2.1"

usage() {
  cat <<'EOF'
Usage:
  scripts/run-example.sh <main-class> [args...]
  scripts/run-example.sh --list
  scripts/run-example.sh --list-full

Runs an rsocket-java example directly with `java`, without using Gradle at runtime.

Prerequisite:
  Build the example classes and module jars once first, for example:

    export JAVA_HOME=$(/usr/libexec/java_home -v 13)
    export PATH="$JAVA_HOME/bin:$PATH"
    ./gradlew :rsocket-examples:classes \
      :rsocket-examples:jar \
      :rsocket-core:jar \
      :rsocket-load-balancer:jar \
      :rsocket-micrometer:jar \
      :rsocket-transport-netty:jar \
      :rsocket-transport-quic:jar \
      :rsocket-transport-h3:jar \
      :rsocket-transport-local:jar

Example:
  scripts/run-example.sh io.rsocket.examples.transport.h3.resume.ResumeFileTransfer

List all runnable examples:
  scripts/run-example.sh --list
EOF
}

if [[ -z "${JAVA_HOME:-}" ]] && command -v /usr/libexec/java_home >/dev/null 2>&1; then
  export JAVA_HOME="$("/usr/libexec/java_home" -v 13)"
fi

if [[ -n "${JAVA_HOME:-}" ]]; then
  export PATH="${JAVA_HOME}/bin:${PATH}"
fi

cd "$ROOT_DIR"

list_examples() {
  if command -v rg >/dev/null 2>&1; then
    rg -l 'public\s+static\s+void\s+main\s*\(' rsocket-examples/src/main/java/io/rsocket/examples
  else
    find rsocket-examples/src/main/java/io/rsocket/examples -type f -name '*.java' -print0 \
      | xargs -0 grep -l 'public[[:space:]]\+static[[:space:]]\+void[[:space:]]\+main[[:space:]]*('
  fi \
    | sort \
    | sed 's#rsocket-examples/src/main/java/##' \
    | sed 's#/#.#g' \
    | sed 's#\.java$##'
}

print_grouped_examples() {
  local current_group=""
  local example

  while IFS= read -r example; do
    local group
    group="$(printf '%s\n' "$example" | sed 's#^io\.rsocket\.examples\.transport\.##' | sed 's#\.[^.]*$##' | tr '.' '/')"
    if [[ "$group" == "$example" ]]; then
      group="other"
    fi

    if [[ "$group" != "$current_group" ]]; then
      if [[ -n "$current_group" ]]; then
        echo
      fi
      printf '%s\n' "$group"
      current_group="$group"
    fi
    printf '  %s\n' "$example"
  done < <(list_examples)
}

if [[ $# -lt 1 ]]; then
  usage
  exit 1
fi

case "${1:-}" in
  --help|-h)
    usage
    exit 0
    ;;
  --list)
    print_grouped_examples
    exit 0
    ;;
  --list-full)
    list_examples
    exit 0
    ;;
esac

MAIN_CLASS="$1"
shift

require_path() {
  local path="$1"
  local help_text="$2"
  if [[ ! -e "$path" ]]; then
    echo "Missing required path: $path" >&2
    echo "$help_text" >&2
    exit 1
  fi
}

find_single_jar() {
  local description="$1"
  shift
  local matches=("$@")
  local runtime_matches=()
  local jar
  for jar in "${matches[@]}"; do
    if [[ "$jar" != *-sources.jar && "$jar" != *-javadoc.jar ]]; then
      runtime_matches+=("$jar")
    fi
  done
  if [[ ${#runtime_matches[@]} -gt 0 ]]; then
    matches=("${runtime_matches[@]}")
  fi
  if [[ ${#matches[@]} -eq 0 ]]; then
    echo "Missing dependency jar for ${description}" >&2
    echo "Try building once with ./gradlew and make sure Gradle dependencies are cached." >&2
    exit 1
  fi
  printf '%s\n' "${matches[0]}"
}

os_name="$(uname -s)"
os_arch="$(uname -m)"
quic_classifier=""
case "${os_name}:${os_arch}" in
  Darwin:arm64) quic_classifier="osx-aarch_64" ;;
  Darwin:x86_64) quic_classifier="osx-x86_64" ;;
  Linux:x86_64) quic_classifier="linux-x86_64" ;;
  Linux:aarch64) quic_classifier="linux-aarch_64" ;;
  MINGW*:x86_64|MSYS*:x86_64|CYGWIN*:x86_64) quic_classifier="windows-x86_64" ;;
esac

require_path "rsocket-examples/build/classes/java/main" \
  "Run the Gradle build step shown in the script usage first."

classpath_entries=(
  "rsocket-examples/build/classes/java/main"
  "rsocket-examples/build/resources/main"
  "rsocket-core/build/classes/java/main"
  "rsocket-load-balancer/build/classes/java/main"
  "rsocket-micrometer/build/classes/java/main"
  "rsocket-transport-netty/build/classes/java/main"
  "rsocket-transport-local/build/classes/java/main"
  "rsocket-transport-quic/build/classes/java/main"
  "rsocket-transport-h3/build/classes/java/main"
)

optional_project_resources=(
  "rsocket-core/build/resources/main"
  "rsocket-load-balancer/build/resources/main"
  "rsocket-micrometer/build/resources/main"
  "rsocket-transport-netty/build/resources/main"
  "rsocket-transport-local/build/resources/main"
  "rsocket-transport-quic/build/resources/main"
  "rsocket-transport-h3/build/resources/main"
)

for path in "${optional_project_resources[@]}"; do
  if [[ -e "$path" ]]; then
    classpath_entries+=("$path")
  fi
done

dependency_roots=(
  "aopalliance"
  "ch.qos.logback"
  "com.netflix.concurrency-limits"
  "io.micrometer"
  "io.netty"
  "io.netty.incubator"
  "io.projectreactor"
  "io.projectreactor.netty"
  "org.hdrhistogram"
  "org.latencyutils"
  "org.reactivestreams"
  "org.slf4j"
)

add_latest_cached_jars() {
  local root="$1"
  local artifact_dir
  while IFS= read -r artifact_dir; do
    local artifact_name
    local preferred_version
    local latest_version
    artifact_name="$(basename "$artifact_dir")"
    if [[ "$artifact_name" == "slf4j-simple" ]]; then
      continue
    fi
    preferred_version=""
    case "$artifact_name" in
      logback-classic|logback-core) preferred_version="1.2.13" ;;
      slf4j-api) preferred_version="1.7.36" ;;
    esac
    if [[ -n "$preferred_version" && -d "$artifact_dir/$preferred_version" ]]; then
      latest_version="$preferred_version"
    else
    latest_version="$(
      find "$artifact_dir" -mindepth 1 -maxdepth 1 -type d -exec basename {} \; | sort -V | tail -n 1
    )"
    fi
    if [[ -z "$latest_version" ]]; then
      continue
    fi
    while IFS= read -r jar; do
      classpath_entries+=("$jar")
    done < <(find "$artifact_dir/$latest_version" -type f -name '*.jar' | sort)
  done < <(find "$root" -mindepth 1 -maxdepth 1 -type d | sort)
}

for root in "${dependency_roots[@]}"; do
  if [[ -d "${CACHE_DIR}/${root}" ]]; then
    add_latest_cached_jars "${CACHE_DIR}/${root}"
  fi
done

if [[ -n "$quic_classifier" ]]; then
  native_quic_root="${CACHE_DIR}/io.netty.incubator/netty-incubator-codec-native-quic"
  if [[ -d "$native_quic_root" ]]; then
    latest_native_quic_version="$(
      find "$native_quic_root" -mindepth 1 -maxdepth 1 -type d -exec basename {} \; | sort -V | tail -n 1
    )"
    native_quic_jars=("${native_quic_root}/${latest_native_quic_version}"/*/*"${quic_classifier}.jar")
    if [[ ${#native_quic_jars[@]} -gt 0 ]]; then
      classpath_entries+=("${native_quic_jars[@]}")
    fi
  fi
fi

tmp_args="/tmp/rsocket-example-cp-$$-$(date +%s).args"
touch "$tmp_args"
cleanup() {
  rm -f "$tmp_args"
}
trap cleanup EXIT

{
  echo "-cp"
  (
    IFS=:
    printf '%s' "${classpath_entries[*]}"
  )
  echo
  echo "$MAIN_CLASS"
  for arg in "$@"; do
    echo "$arg"
  done
} >"$tmp_args"

exec java @"$tmp_args"
