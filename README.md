# PipelinePulse

Turns anyone's GitHub Actions history into the PipelinePulse MySQL database
(ILS Z511 Database Design): 10 relations, constraints, and 13 analysis views.
Each person pulls **their own** GitHub data onto **their own** machine; only the
code and the database design live in this repo.

## Setup (once)

You need Python 3.9+, the GitHub CLI and MySQL 8.0.16+.

```bash
brew install gh mysql             # macOS; on Windows/Linux install gh and MySQL 8 your usual way
brew services start mysql
git clone https://github.com/ChakriOriginals/northstar-pipelines.git
cd northstar-pipelines
python3 -m pip install -r requirements.txt
gh auth login                     # log in with YOUR GitHub account
```

## Run

One command pulls your data, builds the SQL, checks it and loads it into MySQL:

```bash
python3 pipelinepulse.py all --user <your-github-login>
```

Add `-p` if your MySQL root user has a password.

Or step by step:

| Command | What it does |
|---|---|
| `python3 pipelinepulse.py pull --user <login>` | GitHub API → `data/*.csv` (one CSV per relation) |
| `python3 pipelinepulse.py build` | CSVs → `sql/pipelinepulse.sql`, then a self-check of every constraint and business rule |
| `python3 pipelinepulse.py load [-p]` | Runs `sql/pipelinepulse.sql` and `sql/questions.sql` in MySQL |

`pull` options: `--repos a,b` (only these repos), `--exclude a,b`, `--max-runs 300` (runs per workflow).

Then query it, in MySQL Workbench or the terminal:

```bash
mysql -u root pipelinepulse -e "SELECT * FROM v_reliability"
```

Prefer Workbench over the `load` step? Open `sql/pipelinepulse.sql`, run it, then do the same with `sql/questions.sql`.

## Files

| File | Purpose |
|---|---|
| `sql/schema.sql` | The shared database design: tables, keys, CHECK constraints, base views |
| `sql/questions.sql` | The analysis questions, one view each (`v_reliability`, `v_flaky_checks`, …) |
| `pipelinepulse.py` | The CLI above |
| `pull_pipelinepulse.py` | GitHub → CSV exporter; its docstring explains how each column is derived |
| `make_sql.py` | `schema.sql` + CSVs → `sql/pipelinepulse.sql` |
| `check_sql.py` | Self-check: runs the script in SQLite with foreign keys on, plus 11 rule checks |

## Notes

- Only repos **owned** by the account are scanned (not org or collaborator repos), and only ones with GitHub Actions workflows.
- `data/` and `sql/pipelinepulse.sql` contain your repo names, so they are gitignored. Don't commit them.
- `load` drops and recreates the `pipelinepulse` database each time.
- Pulling for a different account overwrites `data/`; run `build` and `load` again afterwards.
