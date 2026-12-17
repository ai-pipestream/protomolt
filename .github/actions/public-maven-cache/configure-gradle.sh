#!/usr/bin/env bash
set -euo pipefail

gradle_home=${1:?Pass the job-local Gradle user home}
mkdir -p "$gradle_home"
# The mirror propagates upstream throttling. Six attempts with exponential
# backoff give the upstream about a minute to recover before Gradle stops.
# Both names are Gradle internals read by ErrorHandlingModuleComponentRepository
# (an unknown name is ignored without warning); re-check them there whenever
# the wrapper or the pinned consumer's Gradle version changes.
# A blank line terminates even a continued final property in an existing file.
printf '\n\n%s\n%s\n' \
  'systemProp.org.gradle.internal.repository.max.tentatives=6' \
  'systemProp.org.gradle.internal.repository.initial.backoff=2000' \
  >> "$gradle_home/gradle.properties"
