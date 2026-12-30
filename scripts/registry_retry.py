"""Retry Docker registry reads and logins without printing token-service responses."""

import os
import subprocess
import sys
import time


def classify(message):
    text = message.lower()
    words = {part.strip("[]():.,") for part in text.split()}
    if words & {"401", "403"}:
        return "registry refused access", False
    if "429" in words or "toomanyrequests" in text or "too many requests" in text:
        return "registry rate limit", True
    if any(len(word) == 3 and word.startswith("5") and word.isdecimal() for word in words):
        return "registry service error", True
    if any(reason in text for reason in ("timed out", "timeout", "deadline exceeded")):
        return "registry timeout", True
    if any(reason in text for reason in ("unauthorized", "forbidden", "denied")):
        return "registry refused access", False
    return "unrecognized Docker failure", False


def run(operation, target):
    env = os.environ.copy()
    token = env.pop("REGISTRY_TOKEN", "")
    password = None
    if operation == "login":
        user = env.pop("REGISTRY_USER", "")
        if not user or not token or target not in ("docker.io", "dhi.io", "ghcr.io"):
            sys.exit("Missing credentials or unsupported login registry")
        command = ["docker", "login", target, "--username", user, "--password-stdin"]
        password = token + "\n"
    elif operation == "pull":
        command = ["docker", "pull", "--quiet", target]
    elif operation == "inspect":
        command = ["docker", "buildx", "imagetools", "inspect", target]
    else:
        sys.exit("Expected login, pull or inspect")

    for attempt in range(1, 4):
        try:
            result = subprocess.run(command, env=env, input=password, capture_output=True,
                                    text=True, timeout=240 if operation == "pull" else 60)
            if result.returncode == 0:
                if operation == "inspect":
                    print(result.stdout, end="")
                return 0
            reason, retryable = classify(result.stderr)
        except subprocess.TimeoutExpired:
            reason, retryable = "registry timeout", True
        retry = retryable and attempt < 3
        action = "retrying" if retry else "stopping"
        print(f"Docker {operation} {target} ({attempt}/3): {reason}, {action}", file=sys.stderr)
        if not retry:
            return 1
        time.sleep(5 * attempt)


if __name__ == "__main__":
    sys.exit(run(*sys.argv[1:]))
