#!/usr/bin/env python3
"""
HCL-Big-Data-PySpark-Ecosystem - interactive backdated Git commit pipeline.

Creates a chronological commit history for Day-01 (2026-11-16) .. Day-12 (2026-11-27).
Standard library only: os, json, random, subprocess, datetime, pathlib.

Usage (from the extracted repository root, e.g. in the VS Code terminal):
    python backdate_commit_pipeline.py
"""
import json
import os
import random
import subprocess
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent
START_DATE = datetime(2026, 11, 16)
NUM_DAYS = 12
UTC_OFFSET = "+05:30"                       # IST
WINDOW_START = 9 * 3600 + 15 * 60           # 09:15:00
WINDOW_END = 22 * 3600 + 45 * 60            # 22:45:00
ROOT_FILES = ["README.md", "repo_metadata.json", "backdate_commit_pipeline.py", ".gitignore"]
CHANGELOG = "CHANGELOG.md"


def git(args, env=None, check=True):
    result = subprocess.run(["git"] + list(args), cwd=ROOT, env=env, capture_output=True, text=True)
    if check and result.returncode != 0:
        raise RuntimeError(f"git {' '.join(args)} failed:\n{result.stdout}\n{result.stderr}")
    return result


def ensure_repository():
    if not (ROOT / ".git").exists():
        print("No .git directory found - running git init")
        git(["init"])
        git(["symbolic-ref", "HEAD", "refs/heads/main"])
    current = git(["symbolic-ref", "--short", "HEAD"], check=False).stdout.strip()
    if current != "main":
        if git(["rev-parse", "--verify", "main"], check=False).returncode == 0:
            git(["checkout", "main"])
        elif git(["rev-parse", "--verify", "HEAD"], check=False).returncode == 0:
            git(["checkout", "-b", "main"])
        else:
            git(["symbolic-ref", "HEAD", "refs/heads/main"])
    print("Active branch: main")


def load_author():
    meta_path = ROOT / "repo_metadata.json"
    if meta_path.exists():
        author = json.loads(meta_path.read_text(encoding="utf-8")).get("author", {})
        return author.get("name", "Shree"), author.get("email", "shree@users.noreply.github.com")
    return "Shree", "shree@users.noreply.github.com"


def identity_env(base_env):
    """Use the user's git config when present; otherwise fall back to the metadata author."""
    env = dict(base_env)
    name = git(["config", "user.name"], check=False).stdout.strip()
    email = git(["config", "user.email"], check=False).stdout.strip()
    meta_name, meta_email = load_author()
    env["GIT_AUTHOR_NAME"] = env["GIT_COMMITTER_NAME"] = name or meta_name
    env["GIT_AUTHOR_EMAIL"] = env["GIT_COMMITTER_EMAIL"] = email or meta_email
    return env


def prompt_int(message):
    while True:
        raw = input(message).strip()
        try:
            return int(raw)
        except ValueError:
            print("  Please enter a whole number.")


def read_limits():
    while True:
        min_commits = prompt_int("Enter minimum commits per day (e.g., 1): ")
        max_commits = prompt_int("Enter maximum commits per day (e.g., 8): ")
        if 1 <= min_commits <= max_commits:
            return min_commits, max_commits
        print("  Invalid range: require 1 <= min <= max. Try again.\n")


def day_folder(index):
    return f"Day-{index + 1:02d}"


def day_files(index):
    """Scaffold first (metadata), then code/data files, README last. CHANGELOG is generated, never listed."""
    folder = ROOT / day_folder(index)
    all_files = sorted(p for p in folder.rglob("*") if p.is_file() and p.name != CHANGELOG)
    rel = [p.relative_to(ROOT).as_posix() for p in all_files]
    first = [f for f in rel if f.endswith("metadata.json")]
    last = [f for f in rel if f.endswith("README.md")]
    middle = [f for f in rel if f not in first and f not in last]
    files = first + middle + last
    if index == 0:
        files = [f for f in ROOT_FILES if (ROOT / f).exists()] + files
    return files


def day_messages(index):
    meta = ROOT / day_folder(index) / "metadata.json"
    if meta.exists():
        messages = json.loads(meta.read_text(encoding="utf-8")).get("commit_messages", [])
        if messages:
            return messages
    return [f"Update {day_folder(index)} materials"]


def pick_messages(pool, count):
    shuffled = random.sample(pool, len(pool))
    chosen = []
    for i in range(count):
        base = shuffled[i % len(shuffled)]
        round_no = i // len(shuffled)
        chosen.append(base if round_no == 0 else f"{base} (follow-up {round_no})")
    return chosen


def random_times(count):
    seconds = sorted(random.sample(range(WINDOW_START, WINDOW_END + 1), count))
    return [(s // 3600, (s % 3600) // 60, s % 60) for s in seconds]


def split_into_chunks(items, parts):
    size, extra = divmod(len(items), parts)
    chunks, start = [], 0
    for i in range(parts):
        end = start + size + (1 if i < extra else 0)
        chunks.append(items[start:end])
        start = end
    return chunks


def append_changelog(index, stamp, message):
    path = ROOT / day_folder(index) / CHANGELOG
    if not path.exists():
        path.write_text(f"# {day_folder(index)} Changelog\n\n", encoding="utf-8")
    with path.open("a", encoding="utf-8") as fh:
        fh.write(f"- {stamp}: {message}\n")
    return path.relative_to(ROOT).as_posix()


def build_units(index, files, commits):
    """Return `commits` lists of paths. Extra commits beyond the file count become changelog updates."""
    if commits <= len(files):
        return [{"paths": chunk, "changelog": False} for chunk in split_into_chunks(files, commits)]
    units = [{"paths": [f], "changelog": False} for f in files]
    units += [{"paths": [], "changelog": True} for _ in range(commits - len(files))]
    return units


def commit_day(index, commits, base_env):
    day_date = START_DATE + timedelta(days=index)
    units = build_units(index, day_files(index), commits)
    messages = pick_messages(day_messages(index), commits)
    times = random_times(commits)
    created = 0

    for unit, message, (hh, mm, ss) in zip(units, messages, times):
        stamp = f"{day_date:%Y-%m-%d}T{hh:02d}:{mm:02d}:{ss:02d}{UTC_OFFSET}"
        paths = list(unit["paths"])
        if unit["changelog"]:
            paths.append(append_changelog(index, stamp, message))
        if paths:
            git(["add", "--"] + paths)
        if git(["diff", "--cached", "--quiet"], check=False).returncode == 0:
            # Nothing staged (e.g. re-run on an existing history): add a changelog line so the commit has a diff.
            paths = [append_changelog(index, stamp, message)]
            git(["add", "--"] + paths)

        env = dict(base_env)
        env["GIT_AUTHOR_DATE"] = stamp
        env["GIT_COMMITTER_DATE"] = stamp
        git(["commit", "-m", message], env=env)
        created += 1
        print(f"  {stamp}  {message}")
    return created


def main():
    print("=== HCL-Big-Data-PySpark-Ecosystem :: backdated commit pipeline ===\n")
    ensure_repository()
    if git(["rev-parse", "--verify", "HEAD"], check=False).returncode == 0:
        print("Note: this repository already has commits; new commits will be added on top.")
    min_commits, max_commits = read_limits()
    env = identity_env(os.environ)

    summary = []
    for index in range(NUM_DAYS):
        day_date = START_DATE + timedelta(days=index)
        count = random.randint(min_commits, max_commits)
        print(f"\n{day_folder(index)} ({day_date:%Y-%m-%d}) -> {count} commit(s)")
        summary.append((day_folder(index), f"{day_date:%Y-%m-%d}", commit_day(index, count, env)))

    print("\n" + "=" * 44)
    print(f"{'Folder':<10}{'Date':<14}{'Commits':>8}")
    print("-" * 44)
    for folder, date_str, created in summary:
        print(f"{folder:<10}{date_str:<14}{created:>8}")
    print("-" * 44)
    print(f"{'TOTAL':<24}{sum(c for _, _, c in summary):>8}")
    print("=" * 44)
    print("\nNext steps:")
    print("  git remote add origin https://github.com/<your-username>/HCL-Big-Data-PySpark-Ecosystem.git")
    print("  git push -u origin main")


if __name__ == "__main__":
    main()
