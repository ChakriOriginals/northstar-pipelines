#!/usr/bin/env python3
"""PipelinePulse CLI: your GitHub Actions history -> the PipelinePulse MySQL database.

    python3 pipelinepulse.py all  --user <github-login>   # pull + build + load, in one go
    python3 pipelinepulse.py pull --user <github-login>   # GitHub -> data/*.csv
    python3 pipelinepulse.py build                        # CSVs -> sql/pipelinepulse.sql, then self-check
    python3 pipelinepulse.py load                         # sql/pipelinepulse.sql + sql/questions.sql -> MySQL

pull extra options go straight to pull_pipelinepulse.py, e.g.
    python3 pipelinepulse.py pull --user alice --repos repo-a,repo-b --max-runs 100
"""
import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path

HERE = Path(__file__).resolve().parent


def run(*cmd, **kw):
    if subprocess.run(cmd, cwd=HERE, **kw).returncode:
        sys.exit(f"FAILED: {' '.join(map(str, cmd))}")


def pull(args, extra):
    env = dict(os.environ)
    if args.user:  # use that gh login's token, so several accounts can live on one machine
        if not shutil.which("gh"):
            sys.exit("GitHub CLI not found. Install it (brew install gh), then: gh auth login")
        tok = subprocess.run(["gh", "auth", "token", "--user", args.user],
                             capture_output=True, text=True)
        if tok.returncode or not tok.stdout.strip():
            sys.exit(f"Not logged in to gh as {args.user}. Run: gh auth login")
        env["GITHUB_TOKEN"] = tok.stdout.strip()
    run(sys.executable, "pull_pipelinepulse.py", *extra, env=env)


def build(args, extra):
    run(sys.executable, "make_sql.py")
    run(sys.executable, "check_sql.py")


def load(args, extra):
    if not shutil.which("mysql"):
        sys.exit("mysql client not found. Install MySQL 8 (brew install mysql), or open "
                 "sql/pipelinepulse.sql then sql/questions.sql in MySQL Workbench and run them.")
    sql = (HERE / "sql" / "pipelinepulse.sql").read_bytes() + b"\n" \
        + (HERE / "sql" / "questions.sql").read_bytes()
    cmd = ["mysql", "-u", "root"]
    if args.password:
        cmd.append("-p")  # mysql asks for it on the terminal
    print("Loading into local MySQL as root "
          "(drops and recreates the pipelinepulse database)", flush=True)
    run(*cmd, input=sql, stdout=subprocess.DEVNULL)
    print("Done. Try: mysql -u root pipelinepulse -e 'SELECT * FROM v_reliability'")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=["pull", "build", "load", "all"])
    ap.add_argument("--user", help="GitHub login to pull from (default: gh's active account)")
    ap.add_argument("-p", "--password", action="store_true", help="prompt for the MySQL password")
    args, extra = ap.parse_known_args()
    if extra and args.command not in ("pull", "all"):
        ap.error(f"unknown options: {' '.join(extra)}")
    steps = {"pull": [pull], "build": [build], "load": [load], "all": [pull, build, load]}
    for step in steps[args.command]:
        step(args, extra)


if __name__ == "__main__":
    main()
