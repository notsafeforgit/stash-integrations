"""Run `uv pip install` using shallow, retried local mirrors for pinned Git deps.

`uv` runs a full-history `git fetch` without retries when resolving commit-pinned
Git dependencies, which regularly trips upstream proxy timeouts (e.g. Codeberg
HTTP 504) and transient HTTP/2 stream resets. Pre-fetching only the exact pinned
commit with `--depth 1` and routing Git transport via `url.<file>.insteadOf`
keeps the canonical upstream URL and commit in installed `direct_url.json`
provenance while avoiding full-history fetches.
"""

import argparse
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time
import tomllib

PINNED_GIT_RE = re.compile(
    r"(?:^|[\s@])git\+(https://[^\s@#;]+)@([0-9a-f]{40})(?=[\s#;]|$)"
)
LOCAL_EXTRAS_RE = re.compile(r"^(?P<path>.+?)(?:\[(?P<extras>[^\]]+)\])?$")


def normalize_name(name):
    return re.sub(r"[-_.]+", "-", name).lower()


def extract_git_pins(requirements):
    pins = {}
    for requirement in requirements:
        match = PINNED_GIT_RE.search(requirement)
        if not match:
            continue
        url, commit = match.group(1), match.group(2)
        pins.setdefault(url, set()).add(commit)
    return {url: sorted(commits) for url, commits in pins.items()}


def discover_pinned_git_deps(install_args):
    """Collect `{repo_url: [commit, ...]}` from install arguments and local pyproject.toml files."""
    requirements = []
    for arg in install_args:
        if arg.startswith("-"):
            continue
        requirements.append(arg)
        spec = arg.split(";", 1)[0].strip()
        match = LOCAL_EXTRAS_RE.match(spec)
        if not match:
            continue
        candidate = Path(match.group("path").strip())
        pyproject = candidate / "pyproject.toml"
        if not pyproject.is_file():
            continue
        data = tomllib.loads(pyproject.read_text(encoding="utf-8"))
        project = data.get("project", {})
        requirements.extend(project.get("dependencies", []))
        extras_raw = match.group("extras")
        if extras_raw:
            optional = {
                normalize_name(key): value
                for key, value in project.get("optional-dependencies", {}).items()
            }
            for extra in extras_raw.split(","):
                name = normalize_name(extra.strip())
                requirements.extend(optional.get(name, []))
    return extract_git_pins(requirements)


def fetch_commit_with_retries(mirror_dir, repo_url, commit, *, attempts=4, backoff=5, sleep=time.sleep):
    env = dict(os.environ)
    env["GIT_TERMINAL_PROMPT"] = "0"
    ref = f"refs/pinned/{commit}"
    for attempt in range(1, attempts + 1):
        cmd = ["git", "-C", str(mirror_dir)]
        if attempt > 1:
            # Fall back to HTTP/1.1 after a failure to avoid transient HTTP/2 stream resets.
            cmd.extend(["-c", "http.version=HTTP/1.1"])
        cmd.extend(["fetch", "--depth", "1", "--no-tags", "--force", repo_url, f"+{commit}:{ref}"])
        result = subprocess.run(cmd, env=env, text=True, capture_output=True)
        if result.returncode == 0:
            resolved = subprocess.check_output(
                ["git", "-C", str(mirror_dir), "rev-parse", "--verify", f"{ref}^{{commit}}"],
                env=env,
                text=True,
            ).strip()
            if resolved != commit:
                raise RuntimeError(f"Fetched commit {resolved!r} does not match pinned {commit!r} for {repo_url}")
            return
        stderr = result.stderr.strip()
        print(
            f"git shallow fetch failed for {repo_url}@{commit} (attempt {attempt}/{attempts}): {stderr}",
            file=sys.stderr,
            flush=True,
        )
        if attempt == attempts:
            raise subprocess.CalledProcessError(result.returncode, cmd, result.stdout, result.stderr)
        sleep(attempt * backoff)


def prepare_mirrors(pins, root_dir, *, attempts=4, backoff=5):
    mirrors = {}
    for index, (repo_url, commits) in enumerate(sorted(pins.items())):
        mirror_dir = Path(root_dir) / f"mirror-{index}.git"
        subprocess.run(["git", "init", "--bare", "-q", str(mirror_dir)], check=True)
        subprocess.run(
            ["git", "-C", str(mirror_dir), "config", "uploadpack.allowAnySHA1InWant", "true"],
            check=True,
        )
        subprocess.run(
            ["git", "-C", str(mirror_dir), "config", "uploadpack.allowReachableSHA1InWant", "true"],
            check=True,
        )
        for commit in commits:
            fetch_commit_with_retries(mirror_dir, repo_url, commit, attempts=attempts, backoff=backoff)
        mirrors[repo_url] = mirror_dir
    return mirrors


def build_git_config_env(base_env, mirrors):
    env = dict(base_env)
    count = int(env.get("GIT_CONFIG_COUNT", "0"))
    entries = [
        (f"url.{mirror_dir.resolve().as_uri()}.insteadOf", repo_url)
        for repo_url, mirror_dir in sorted(mirrors.items())
    ]
    for key, value in entries:
        env[f"GIT_CONFIG_KEY_{count}"] = key
        env[f"GIT_CONFIG_VALUE_{count}"] = value
        count += 1
    if entries:
        env["GIT_CONFIG_COUNT"] = str(count)
    return env


def is_offline(install_args, env):
    if "--offline" in install_args:
        return True
    return env.get("UV_OFFLINE", "").strip().lower() in {"1", "true", "yes", "on"}


def parse_args(argv):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--uv", default="uv", help="Path to the uv binary")
    parser.add_argument("--python", required=True, help="Target Python interpreter for uv pip install")
    parser.add_argument("--attempts", type=int, default=4, help="Max fetch attempts per pinned commit")
    parser.add_argument("--backoff", type=float, default=5.0, help="Linear retry backoff multiplier in seconds")
    parser.add_argument("install_args", nargs=argparse.REMAINDER, help="Arguments forwarded to `uv pip install`")
    args = parser.parse_args(argv)
    install_args = list(args.install_args)
    if install_args and install_args[0] == "--":
        install_args = install_args[1:]
    if not install_args:
        parser.error("Expected at least one argument to pass to `uv pip install`")
    args.install_args = install_args
    return args


def main(argv=None):
    args = parse_args(sys.argv[1:] if argv is None else argv)
    cmd = [args.uv, "pip", "install", "--python", args.python, *args.install_args]
    pins = {} if is_offline(args.install_args, os.environ) else discover_pinned_git_deps(args.install_args)
    if not pins:
        subprocess.run(cmd, check=True)
        return 0
    with tempfile.TemporaryDirectory(prefix="stash-git-mirrors-") as temp_dir:
        mirrors = prepare_mirrors(pins, temp_dir, attempts=args.attempts, backoff=args.backoff)
        env = build_git_config_env(os.environ, mirrors)
        subprocess.run(cmd, env=env, check=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
