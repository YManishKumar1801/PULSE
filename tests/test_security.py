import subprocess

from check_security import (
    REQUIRED_IGNORE_ENTRIES,
    missing_ignore_entries,
    scan_text,
    scan_tree,
    tracked_sensitive_files,
)


def test_scan_text_finds_and_masks_common_secret_shapes():
    findings = scan_text(
        '\n'.join(
            [
                'api_key = "AIza12345678901234567890123456789012345"',
                'mongo = "mongodb+srv://student:secretpassword@cluster.example/db"',
                '-----BEGIN PRIVATE KEY-----',
            ]
        )
    )

    assert [finding["type"] for finding in findings] == [
        "Google API key",
        "MongoDB URI with credentials",
        "Private key block",
    ]
    assert all("123456789" not in finding["sample"] for finding in findings)
    assert all("secretpassword" not in finding["sample"] for finding in findings)


def test_scan_tree_skips_env_and_oversized_files(tmp_path):
    (tmp_path / "app.py").write_text('password = "this_is_a_long_secret_value"\n', encoding="utf-8")
    (tmp_path / ".env").write_text('API_KEY="AIza12345678901234567890123456789012345"\n', encoding="utf-8")
    large = tmp_path / "large.py"
    large.write_bytes(b"x" * 2_000_001)

    results = scan_tree(str(tmp_path))

    assert len(results) == 1
    assert results[0]["file"] == "app.py"
    assert results[0]["type"] == "Hardcoded secret assignment"


def test_missing_ignore_entries_reports_only_absent_entries(tmp_path):
    ignore = tmp_path / ".gitignore"
    ignore.write_text(".env\n*.session\n", encoding="utf-8")

    assert missing_ignore_entries(str(tmp_path)) == [".streamlit/secrets.toml"]


def test_missing_ignore_entries_reports_everything_when_file_is_absent(tmp_path):
    assert missing_ignore_entries(str(tmp_path)) == list(REQUIRED_IGNORE_ENTRIES)


def test_tracked_sensitive_files_finds_credentials_in_git_index(tmp_path):
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    (tmp_path / "secrets.toml").write_text("[auth]\nclient_secret='example'\n", encoding="utf-8")
    (tmp_path / ".env.example").write_text("API_KEY=placeholder\n", encoding="utf-8")
    subprocess.run(["git", "add", "secrets.toml", ".env.example"], cwd=tmp_path, check=True)

    assert tracked_sensitive_files(str(tmp_path)) == ["secrets.toml"]
