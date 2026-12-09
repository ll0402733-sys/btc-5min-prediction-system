"""Audit the exact Git index; report locations only, never matched secret values."""
from __future__ import annotations
import re
import subprocess
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
ROOT_FILES = {"README.md", "LICENSE", "CONTRIBUTING.md", "requirements.txt", "requirements-dev.txt",
              "pytest.ini", "conftest.py", ".gitignore"}
PATTERNS = {
    "private_key_or_wallet_literal": re.compile(r"\b0x[0-9a-fA-F]{40,}\b"),
    "long_hex_literal": re.compile(r"(?<![\w])(?:[0-9a-fA-F]{64})(?![\w])"),
    "github_token": re.compile(r"\b(?:gh[pousr]_[A-Za-z0-9_]{20,}|github_pat_[A-Za-z0-9_]{20,})"),
    "predict_key": re.compile(r"\bpred_sk_[A-Za-z0-9_-]{16,}"),
    "private_key_pem": re.compile(r"-----BEGIN (?:EC |RSA |OPENSSH )?PRIVATE KEY-----"),
    "credential_url": re.compile(r"https?://[^\s/:'\"]+:[^\s/@'\"]+@"),
    "jwt": re.compile(r"\beyJ[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{20,}\.[A-Za-z0-9_-]{20,}"),
    "literal_secret_assignment": re.compile(
        r'''(?i)(?:api[_-]?key|private[_-]?key|secret[_-]?key|signer[_-]?private[_-]?key)\s*["']?\s*[:=]\s*["']([A-Za-z0-9_+/-]{24,})["']'''),
}

def allowed_path(name):
    path = Path(name)
    if name in ROOT_FILES:
        return True
    if name in {"config/binance.env.example", "config/predict.env.example", ".github/workflows/tests.yml"}:
        return True
    return path.parts[0] in {"app", "tools", "tests", "docs"} and path.suffix in {".py", ".md"}

def scan_text(text):
    hits = []
    for label, pattern in PATTERNS.items():
        for found in pattern.finditer(text):
            hits.append((text.count("\n", 0, found.start()) + 1, label))
    return hits

def main():
    raw = subprocess.check_output(["git", "ls-files", "--stage", "-z"], cwd=REPO)
    entries = [entry for entry in raw.decode("utf-8").split("\0") if entry]
    if not entries:
        raise SystemExit("No tracked files. Stage the reviewed allowlist before auditing.")
    failures = []
    for entry in entries:
        metadata, name = entry.split("\t", 1)
        mode, _, stage = metadata.split()
        if mode != "100644" or stage != "0" or not allowed_path(name):
            failures.append(f"{name}: unapproved path, file type or merge stage")
            continue
        data = subprocess.check_output(["git", "show", f":{name}"], cwd=REPO)
        if len(data) > 1_000_000 or b"\0" in data:
            failures.append(f"{name}: oversized or binary file")
            continue
        try:
            text = data.decode("utf-8-sig")
        except UnicodeError:
            failures.append(f"{name}: unsupported encoding")
            continue
        failures.extend(f"{name}:{line}: {label}" for line, label in scan_text(text))
        if name.endswith(".env.example"):
            for line in text.splitlines():
                if line.strip() and not line.lstrip().startswith("#"):
                    if "=" not in line or line.split("=", 1)[1].strip():
                        failures.append(f"{name}: example configuration contains a nonempty value")
    if failures:
        print("\n".join(failures))
        raise SystemExit(1)
    print(f"PASS: reviewed {len(entries)} staged text files; no forbidden paths or detected credential literals.")
    print("Pattern scanning is one check, not a guarantee; inspect the complete staged diff before publishing.")

if __name__ == "__main__":
    main()
