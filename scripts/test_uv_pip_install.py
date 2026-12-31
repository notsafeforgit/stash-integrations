from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from uv_pip_install import (
    build_git_config_env,
    discover_pinned_git_deps,
    extract_git_pins,
    fetch_commit_with_retries,
    is_offline,
    prepare_mirrors,
)


COMMIT_A = "a" * 40
COMMIT_B = "b" * 40


class UvPipInstallTests(unittest.TestCase):
    def test_extract_git_pins_parses_exact_commit_requirements_only(self):
        pins = extract_git_pins([
            f"gallery-dl @ git+https://codeberg.org/mikf/gallery-dl.git@{COMMIT_A}",
            f"yt-dlp[curl-cffi] @ git+https://github.com/yt-dlp/yt-dlp.git@{COMMIT_B}; python_version >= '3.12'",
            "floating @ git+https://example.test/floating.git@master",
            "requests>=2.32",
        ])
        self.assertEqual(pins, {
            "https://codeberg.org/mikf/gallery-dl.git": [COMMIT_A],
            "https://github.com/yt-dlp/yt-dlp.git": [COMMIT_B],
        })

    def test_discover_pinned_git_deps_reads_requested_extras_only(self):
        with tempfile.TemporaryDirectory() as temporary:
            pkg = Path(temporary) / "pkg"
            pkg.mkdir()
            (pkg / "pyproject.toml").write_text(
                "[project]\n"
                'name = "demo"\n'
                'version = "0.1.0"\n'
                'dependencies = ["base @ git+https://example.test/base.git@' + COMMIT_A + '"]\n'
                "[project.optional-dependencies]\n"
                'gallery = ["dl @ git+https://codeberg.org/mikf/gallery-dl.git@' + COMMIT_B + '"]\n'
                'unused = ["other @ git+https://example.test/other.git@' + ("c" * 40) + '"]\n',
                encoding="utf-8",
            )
            pins = discover_pinned_git_deps([f"{pkg}[gallery]", "--no-deps"])
            self.assertEqual(pins, {
                "https://example.test/base.git": [COMMIT_A],
                "https://codeberg.org/mikf/gallery-dl.git": [COMMIT_B],
            })

    def test_build_git_config_env_preserves_existing_entries(self):
        with tempfile.TemporaryDirectory() as temporary:
            mirror = Path(temporary) / "mirror-0.git"
            mirror.mkdir()
            env = build_git_config_env(
                {
                    "GIT_CONFIG_COUNT": "1",
                    "GIT_CONFIG_KEY_0": "http.lowSpeedLimit",
                    "GIT_CONFIG_VALUE_0": "1000",
                },
                {"https://codeberg.org/mikf/gallery-dl.git": mirror},
            )
            self.assertEqual(env["GIT_CONFIG_COUNT"], "2")
            self.assertEqual(env["GIT_CONFIG_KEY_0"], "http.lowSpeedLimit")
            self.assertEqual(env["GIT_CONFIG_VALUE_0"], "1000")
            self.assertEqual(env["GIT_CONFIG_KEY_1"], f"url.{mirror.resolve().as_uri()}.insteadOf")
            self.assertEqual(env["GIT_CONFIG_VALUE_1"], "https://codeberg.org/mikf/gallery-dl.git")

    def test_fetch_commit_retries_with_http1_fallback(self):
        calls = []
        sleeps = []

        def fake_run(cmd, **_kwargs):
            calls.append(cmd)
            if len(calls) == 1:
                return subprocess.CompletedProcess(cmd, 128, "", "fatal: 504")
            return subprocess.CompletedProcess(cmd, 0, "", "")

        with (
            patch("uv_pip_install.subprocess.run", side_effect=fake_run),
            patch("uv_pip_install.subprocess.check_output", return_value=f"{COMMIT_A}\n"),
        ):
            fetch_commit_with_retries(
                Path("/tmp/mirror.git"),
                "https://codeberg.org/mikf/gallery-dl.git",
                COMMIT_A,
                attempts=3,
                backoff=5,
                sleep=sleeps.append,
            )
        self.assertEqual(len(calls), 2)
        self.assertNotIn("http.version=HTTP/1.1", calls[0])
        self.assertIn("http.version=HTTP/1.1", calls[1])
        self.assertEqual(sleeps, [5])

    def test_prepare_mirrors_serves_exact_commit_over_insteadof(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            upstream = root / "upstream"
            upstream.mkdir()
            subprocess.run(["git", "init", "-q", str(upstream)], check=True)
            subprocess.run(["git", "-C", str(upstream), "config", "user.email", "test@example.test"], check=True)
            subprocess.run(["git", "-C", str(upstream), "config", "user.name", "Test"], check=True)
            (upstream / "README.txt").write_text("hello\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(upstream), "add", "README.txt"], check=True)
            subprocess.run(["git", "-C", str(upstream), "commit", "-q", "-m", "initial"], check=True)
            (upstream / "README.txt").write_text("second\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(upstream), "commit", "-q", "-am", "second"], check=True)
            commit = subprocess.check_output(["git", "-C", str(upstream), "rev-parse", "HEAD"], text=True).strip()

            mirrors_dir = root / "mirrors"
            mirrors_dir.mkdir()
            mirrors = prepare_mirrors({upstream.resolve().as_uri(): [commit]}, mirrors_dir, attempts=1, backoff=0)

            # Simulate uv's git fetch + rev-parse using an upstream HTTPS URL redirected via insteadOf.
            fake_https = "https://codeberg.example.test/mikf/gallery-dl.git"
            env = build_git_config_env({}, {fake_https: mirrors[upstream.resolve().as_uri()]})
            client = root / "client.git"
            subprocess.run(["git", "init", "--bare", "-q", str(client)], check=True)
            subprocess.run(
                [
                    "git", "-C", str(client), "fetch", "--force", "--update-head-ok",
                    fake_https, f"+{commit}:refs/commit/{commit}",
                ],
                env=env,
                check=True,
                capture_output=True,
            )
            fetched = subprocess.check_output(
                ["git", "-C", str(client), "rev-parse", f"{commit}^0"],
                text=True,
            ).strip()
            self.assertEqual(fetched, commit)

    def test_is_offline_respects_flag_and_env(self):
        self.assertTrue(is_offline(["--offline", "./pkg"], {}))
        self.assertTrue(is_offline(["./pkg"], {"UV_OFFLINE": "1"}))
        self.assertFalse(is_offline(["./pkg"], {}))


if __name__ == "__main__":
    unittest.main()
