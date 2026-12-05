#!/usr/bin/env python3
"""Export PipelinePulse metadata from a GitHub account into the 10 relations
of the PipelinePulse schema (one CSV per relation).

Usually run through the CLI: python3 pipelinepulse.py pull --user <github-login>

Usage:
    export GITHUB_TOKEN=$(gh auth token --user <github-login>)
    python3 pull_pipelinepulse.py                      # all repos you own
    python3 pull_pipelinepulse.py --repos repo-a,repo-b
    python3 pull_pipelinepulse.py --out data --max-runs 300

Only GitHub data is exported. The northstar-pipelines repo (the USGS
earthquake ingest) is excluded by default; change it with --exclude.

Everything comes from the GitHub API. Columns GitHub has no field for
(StepType, CheckType, Severity, IncidentType) are derived from real names
with the fixed rules in classify_* below, so the rules can be cited in the
report. All timestamps are written in UTC as "YYYY-MM-DD HH:MM:SS".

Column meanings worth stating in the report:
  CHECK_RESULT.FailedRows    = failure annotations GitHub logged (0 for a pass)
  CHECK_RESULT.ObservedValue = how long the check step ran, in seconds
  QUALITY_CHECK.Description  = the command the step runs, from the workflow file
  INCIDENT                   = a streak of failed runs on the repo's default branch
  PIPELINE_RUN.RowsProcessed = always NULL: GitHub has no row counts
"""
import argparse
import csv
import os
import re
import subprocess
import sys
import time
from base64 import b64decode
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import requests
import yaml as yamllib

API = "https://api.github.com"
FAILED = {"FAILURE", "STARTUP_FAILURE", "TIMED_OUT"}

# ---------------------------------------------------------------- HTTP ----

def make_session():
    token = os.getenv("GITHUB_TOKEN")
    if not token:
        try:
            token = subprocess.run(["gh", "auth", "token"], capture_output=True,
                                   text=True, check=True).stdout.strip()
        except Exception:
            token = ""
    if not token:
        sys.exit("No token. Run: export GITHUB_TOKEN=$(gh auth token --user <you>)")
    s = requests.Session()
    s.headers.update({"Accept": "application/vnd.github+json",
                      "Authorization": f"Bearer {token}",
                      "X-GitHub-Api-Version": "2022-11-28"})
    return s


S = make_session()


def get(url, params=None):
    """GET with rate-limit handling. Returns the response, or None on 403/404/410."""
    for attempt in range(4):
        try:
            r = S.get(url, params=params, timeout=30)
        except requests.RequestException:
            if attempt == 3:
                raise
            time.sleep(2 ** attempt)
            continue
        if r.status_code >= 500 and attempt < 3:     # transient GitHub errors
            time.sleep(2 ** attempt)
            continue
        if r.status_code in (404, 410):
            return None
        if r.status_code == 429 or (r.status_code == 403 and
                                    r.headers.get("X-RateLimit-Remaining") == "0"):
            reset = int(r.headers.get("X-RateLimit-Reset", time.time() + 60))
            wait = int(r.headers.get("Retry-After", max(5, reset - time.time())))
            if wait > 120 or attempt == 3:
                sys.exit(f"GitHub rate limit hit; try again in {wait // 60 + 1} min.")
            time.sleep(wait)
            continue
        if r.status_code == 403:      # Actions disabled, no access, etc.
            return None
        r.raise_for_status()
        return r
    return None


def get_all(url, key=None, limit=None, **params):
    items, params = [], {"per_page": 100, **params}
    while url:
        r = get(url, params)
        if r is None:
            break
        data = r.json()
        items.extend(data[key] if key else data)
        if limit and len(items) >= limit:
            return items[:limit]
        url, params = r.links.get("next", {}).get("url"), None
    return items


def pmap(fn, items, workers=8):
    with ThreadPoolExecutor(workers) as ex:
        return list(ex.map(fn, items))

# ------------------------------------------------------------- helpers ----

def ts(value):
    """GitHub ISO timestamp (Z or offset, maybe millis) -> UTC 'YYYY-MM-DD HH:MM:SS'."""
    if not value:
        return ""
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def base_job(name):
    """'test (ubuntu, 3.12)' -> 'test' so matrix copies collapse into one job."""
    return re.sub(r"\s*\(.*\)\s*$", "", name or "")


def is_housekeeping(step_name):
    return step_name in ("Set up job", "Complete job") or step_name.startswith("Post ")


def classify_step(name):
    n = re.sub(r"--no-[\w-]+", "", name.lower())     # 'npm ci --no-audit' is not an audit
    if re.match(r"(run )?(install|set ?up|setup)\b", n) or "actions/setup-" in n:
        return "TRANSFORM"
    if re.search(r"lint|\btests?\b|pytest|vitest|jest|e2e|playwright|typecheck|type[- ]check"
                 r"|\btsc\b|mypy|ruff|eslint|audit|gitleaks|secret|scan|validat|verif"
                 r"|check(?!out)|\beval|licen", n):
        return "VALIDATE"
    if re.search(r"checkout|download|\bcurl\b|wget|extract|fetch|\bpull\b|clone", n):
        return "EXTRACT"
    if re.search(r"upload|deploy|publish|release|\bpush\b|pages|\bload\b", n):
        return "LOAD"
    return "TRANSFORM"


def classify_check(name):
    n = re.sub(r"--no-[\w-]+", "", name.lower())
    if re.search(r"\btests?\b|pytest|vitest|jest|e2e|playwright|\beval", n):
        return "TEST", "MEDIUM"
    if re.search(r"audit|secret|gitleaks|scan|vulnerab|licen|codeql|trivy", n):
        return "SECURITY", "HIGH"
    if re.search(r"empty|null|missing|present|count|complete", n):
        return "COMPLETENESS", "HIGH"
    if re.search(r"lint|ruff|eslint|typecheck|type[- ]check|\btsc\b|mypy|format|prettier", n):
        return "STATIC_ANALYSIS", "LOW"
    return "VALIDITY", "MEDIUM"


def norm_artifact(name):
    """Collapse per-run artifact names into one logical dataset name."""
    if name.endswith(".dockerbuild"):
        return "docker-build-record"
    return re.sub(r"([-_.](\d+|[0-9a-f]{7,40}))+$", "", name) or name


def artifact_format(name):
    if name == "docker-build-record":
        return "DOCKERBUILD"
    if "." in name:
        return name.rsplit(".", 1)[1].upper()
    if "report" in name:
        return "HTML"
    return "ZIP"


def yaml_steps(yaml):
    """Step names straight from a workflow file, for workflows that never ran a step.
    Uses GitHub's own naming: an unnamed 'uses: x' step shows as 'Run x'."""
    names = []
    for m in re.finditer(r"^\s*-\s+(name|uses|run):\s*(.+)$", yaml or "", re.M):
        key, val = m.group(1), m.group(2).strip().strip("\"'")
        if val in ("|", ">", "|-", ">-"):
            val = "multi-line script"
        names.append(val if key == "name" else f"Run {val}")
    return names


def step_commands(text):
    """{step name: command} for the named steps of a workflow file. Unnamed steps
    are left out: GitHub already names them 'Run <command>', so it would repeat."""
    try:
        wf = yamllib.safe_load(text or "") or {}
    except yamllib.YAMLError:
        return {}
    cmds = {}
    for job in (wf.get("jobs") or {}).values():
        for st in (job or {}).get("steps") or []:
            if isinstance(st, dict) and st.get("name") and (st.get("run") or st.get("uses")):
                cmd = " ".join(str(st.get("run") or f"uses {st['uses']}").split())
                cmds[str(st["name"])] = cmd if len(cmd) <= 500 else cmd[:497] + "..."
    return cmds


def seconds(start, end):
    if not (start and end):
        return ""
    t0, t1 = (datetime.fromisoformat(v.replace("Z", "+00:00")) for v in (start, end))
    return max(0, int((t1 - t0).total_seconds()))


RUN_ID_RE = re.compile(r"/actions/runs/(\d+)")

# ---------------------------------------------------------------- main ----

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data")
    ap.add_argument("--max-runs", type=int, default=300, help="runs per workflow")
    ap.add_argument("--repos", default="", help="comma-separated repo names to include")
    ap.add_argument("--exclude", default="northstar-pipelines",
                    help="comma-separated repo names to leave out ('' to keep all)")
    args = ap.parse_args()
    only = {r.strip().lower() for r in args.repos.split(",") if r.strip()}
    skip = {r.strip().lower() for r in args.exclude.split(",") if r.strip()}

    # ---- 1. repos, workflows, YAML -------------------------------------
    repos = get_all(f"{API}/user/repos", affiliation="owner")
    if only:
        repos = [r for r in repos if r["name"].lower() in only]
    repos = [r for r in repos if r["name"].lower() not in skip]
    print(f"Scanning {len(repos)} repos")

    pipelines = {}                       # wf_id -> info
    for repo in repos:
        full = repo["full_name"]
        for wf in get_all(f"{API}/repos/{full}/actions/workflows", key="workflows"):
            yaml = None                  # None = GitHub-managed (Pages, Dependabot)
            if wf["path"].startswith(".github/"):
                r = get(f"{API}/repos/{full}/contents/{wf['path']}")
                yaml = b64decode(r.json()["content"]).decode("utf-8", "replace") if r else ""
            pipelines[wf["id"]] = {"wf": wf, "repo": repo, "yaml": yaml,
                                   "cmds": step_commands(yaml)}
    print(f"Found {len(pipelines)} workflows")
    if not pipelines:  # keep the previous data/ instead of overwriting it with empty CSVs
        sys.exit("No GitHub Actions workflows in the repos this account owns; nothing exported.")

    # ---- 2. runs and jobs ----------------------------------------------
    runs = {}                            # run_id -> run
    for wf_id, p in pipelines.items():
        full = p["repo"]["full_name"]
        p["runs"] = get_all(f"{API}/repos/{full}/actions/workflows/{wf_id}/runs",
                            key="workflow_runs", limit=args.max_runs)
        for run in p["runs"]:
            runs[run["id"]] = run
    print(f"Fetching jobs for {len(runs)} runs")
    run_ids = list(runs)
    job_lists = pmap(lambda rid: get_all(
        f"{API}/repos/{runs[rid]['repository']['full_name']}/actions/runs/{rid}/jobs",
        key="jobs"), run_ids)
    jobs = dict(zip(run_ids, job_lists))

    failed_jobs = [(rid, j) for rid in run_ids for j in jobs[rid] if j["conclusion"] == "failure"]
    print(f"Fetching annotations for {len(failed_jobs)} failed jobs")
    ann_lists = pmap(lambda t: get_all(
        f"{API}/repos/{runs[t[0]]['repository']['full_name']}/check-runs/{t[1]['id']}/annotations"),
        failed_jobs)
    annotations = {j["id"]: [a for a in anns if a.get("annotation_level") == "failure"]
                   for (_, j), anns in zip(failed_jobs, ann_lists)}

    # ---- 3. PIPELINE / PIPELINE_RUN ------------------------------------
    T = defaultdict(list)                # relation name -> rows
    run_end = {}
    names = set()
    for wf_id, p in pipelines.items():
        wf, repo = p["wf"], p["repo"]
        name = f"{repo['name']}/{wf['name']}"
        if name.lower() in names:        # two workflows with one name would break uq_pipeline_name
            name += f" ({wf['path'].rsplit('/', 1)[-1]})"
        names.add(name.lower())
        T["pipeline"].append({"PipelineID": wf_id,
                              "PipelineName": name,
                              "Status": wf["state"].upper(),
                              "Description": wf["path"]})
        for run in p["runs"]:
            done = run["status"] == "completed"
            # A re-run keeps jobs from the earlier attempt, which start before run_started_at.
            start = min([ts(run.get("run_started_at") or run["created_at"])] +
                        [ts(j["started_at"]) for j in jobs[run["id"]] if j.get("started_at")])
            ends = [ts(j["completed_at"]) for j in jobs[run["id"]] if j.get("completed_at")]
            end = (max(ends) if ends else start) if done else ""
            run_end[run["id"]] = end
            T["pipeline_run"].append({"PipelineID": wf_id, "RunNo": run["run_number"],
                                      "StartTime": start, "EndTime": end,
                                      "RunStatus": (run["conclusion"] or run["status"]).upper(),
                                      "RowsProcessed": ""})

    # ---- 4. PIPELINE_STEP (definition = latest run that has steps) ------
    for wf_id, p in pipelines.items():
        for run in p["runs"]:            # newest first
            seen, order = set(), 0
            rows = []
            for job in jobs[run["id"]]:
                jb = base_job(job["name"])
                for st in job.get("steps") or []:
                    if is_housekeeping(st["name"]) or (jb, st["name"]) in seen:
                        continue
                    seen.add((jb, st["name"]))
                    order += 1
                    rows.append({"StepName": st["name"], "StepType": classify_step(st["name"]),
                                 "StepOrder": order, "Description": f"Job: {jb}",
                                 "PipelineID": wf_id})
            if rows:
                T["pipeline_step"].extend(rows)
                break
        else:                            # never ran a step: read the workflow file
            for order, name in enumerate(yaml_steps(p["yaml"]), 1):
                T["pipeline_step"].append({"StepName": name, "StepType": classify_step(name),
                                           "StepOrder": order,
                                           "Description": "From workflow file (no executed runs)",
                                           "PipelineID": wf_id})
    for i, row in enumerate(T["pipeline_step"], 1):
        row["StepID"] = i

    # ---- 5. DATA_SOURCE / DATASET / USES_DATA --------------------------
    source_ids, dataset_ids, uses = {}, {}, {}

    def add_source(key, name, stype, loc, status):
        if key not in source_ids:
            source_ids[key] = len(source_ids) + 1
            T["data_source"].append({"SourceID": source_ids[key], "SourceName": name,
                                     "SourceType": stype, "SourceLocation": loc,
                                     "SourceStatus": status})
        return source_ids[key]

    def add_dataset(key, name, fmt, loc, source_id):
        if key not in dataset_ids:
            dataset_ids[key] = len(dataset_ids) + 1
            T["dataset"].append({"DatasetID": dataset_ids[key], "DatasetName": name,
                                 "DataFormat": fmt, "StorageLocation": loc,
                                 "SourceID": source_id})
        return dataset_ids[key]

    def use(wf_id, ds_id, role):
        uses.setdefault((wf_id, ds_id), role)

    primary_input = {}                   # wf_id -> dataset the checks validate
    repos_with_wf = {p["repo"]["full_name"]: p["repo"] for p in pipelines.values()}
    src_dataset = {}
    for full, repo in repos_with_wf.items():
        sid = add_source(("repo", full), repo["name"], "GIT_REPOSITORY", repo["html_url"],
                         "ARCHIVED" if repo.get("archived") else "ACTIVE")
        # Dataset names drop the repo prefix: SourceID already says which repo.
        src_dataset[full] = add_dataset(("src", full), "source", "GIT",
                                        f"{repo['html_url']}/tree/{repo['default_branch']}", sid)

    # Inputs: the repo's own source code, for workflows that check it out
    for wf_id, p in pipelines.items():
        full, yaml = p["repo"]["full_name"], p["yaml"]
        if yaml is None or "actions/checkout" in yaml:
            use(wf_id, src_dataset[full], "INPUT")

    # Outputs: artifacts (linked to the run, and so the workflow, that made them)
    def wf_of_run(full, run_id):
        if run_id is None:
            return None
        if run_id in runs:
            return runs[run_id]["workflow_id"]
        r = get(f"{API}/repos/{full}/actions/runs/{run_id}")
        if r:
            runs[run_id] = r.json()
            return runs[run_id]["workflow_id"]
        return None

    for full, repo in repos_with_wf.items():
        sid = source_ids[("repo", full)]
        for art in get_all(f"{API}/repos/{full}/actions/artifacts", key="artifacts"):
            name = norm_artifact(art["name"])
            ds = add_dataset(("art", full, name), name,
                             artifact_format(name),
                             f"github-actions://{full}/artifacts/{name}", sid)
            wf_id = wf_of_run(full, (art.get("workflow_run") or {}).get("id"))
            if wf_id in pipelines:
                use(wf_id, ds, "OUTPUT")

        # Deployments (environment = deployed data product)
        latest = {}
        for d in get_all(f"{API}/repos/{full}/deployments"):
            if d["environment"] not in latest or d["created_at"] > latest[d["environment"]]["created_at"]:
                latest[d["environment"]] = d
        for env, d in latest.items():
            st = (get_all(f"{API}/repos/{full}/deployments/{d['id']}/statuses", limit=1) or [{}])[0]
            env_url = st.get("environment_url") or ""
            ds = add_dataset(("env", full, env), f"deploy-{env}",
                             "WEBSITE" if env_url or "pages" in env else "DEPLOYMENT",
                             env_url or f"{repo['html_url']}/deployments/{env}", sid)
            m = RUN_ID_RE.search(st.get("log_url") or st.get("target_url") or "")
            wf_id = wf_of_run(full, int(m.group(1))) if m else None
            if wf_id in pipelines:
                use(wf_id, ds, "OUTPUT")

        # Releases
        rels = get_all(f"{API}/repos/{full}/releases")
        if rels:
            exts = sorted({a["name"].rsplit(".", 1)[-1].upper()
                           for r in rels for a in r["assets"] if "." in a["name"]})
            ds = add_dataset(("rel", full), "releases",
                             "/".join(exts) or "RELEASE", f"{repo['html_url']}/releases", sid)
            for wf_id, p in pipelines.items():
                if p["repo"]["full_name"] == full and re.search(
                        r"action-gh-release|gh release (create|upload)|release-action|goreleaser",
                        p["yaml"] or ""):
                    use(wf_id, ds, "OUTPUT")

    # Inputs: artifacts a workflow downloads from another run
    for wf_id, p in pipelines.items():
        full = p["repo"]["full_name"]
        for m in re.finditer(r"uses:\s*actions/download-artifact[^\n]*\n((?:[ \t]+.*\n){0,6})",
                             p["yaml"] or ""):
            nm = re.search(r"name:\s*[\"']?([\w.\-]+)", m.group(1))
            key = ("art", full, norm_artifact(nm.group(1))) if nm else None
            if key in dataset_ids:
                use(wf_id, dataset_ids[key], "INPUT")

    # Business rule: every pipeline uses at least one dataset
    for wf_id, p in pipelines.items():
        if not any(k[0] == wf_id for k in uses):
            use(wf_id, src_dataset[p["repo"]["full_name"]], "INPUT")
        primary_input.setdefault(wf_id, src_dataset[p["repo"]["full_name"]])

    for (wf_id, ds), role in uses.items():
        T["uses_data"].append({"PipelineID": wf_id, "DatasetID": ds, "DataRole": role})

    # ---- 6. DATASET_DEPENDENCY: each output depends on its pipeline's inputs
    deps = set()
    for wf_id in pipelines:
        ins = [ds for (w, ds), r in uses.items() if w == wf_id and r == "INPUT"]
        outs = [ds for (w, ds), r in uses.items() if w == wf_id and r == "OUTPUT"]
        deps.update((i, o) for i in ins for o in outs if i != o)
    T["dataset_dependency"] = [{"UpstreamDatasetID": i, "DownstreamDatasetID": o}
                               for i, o in sorted(deps)]

    # ---- 7. QUALITY_CHECK / CHECK_RESULT -------------------------------
    check_ids = {}
    for wf_id, p in pipelines.items():
        for run in p["runs"]:
            for job in jobs[run["id"]]:
                jb = base_job(job["name"])
                for st in job.get("steps") or []:
                    key = (wf_id, jb, st["name"])
                    if key in check_ids or is_housekeeping(st["name"]) \
                            or classify_step(st["name"]) != "VALIDATE":
                        continue
                    ctype, sev = classify_check(st["name"])
                    check_ids[key] = len(check_ids) + 1
                    T["quality_check"].append({
                        "CheckID": check_ids[key], "CheckName": st["name"],
                        "CheckType": ctype, "Severity": sev,
                        "Description": p["cmds"].get(st["name"], ""),
                        "DatasetID": primary_input[wf_id]})

    status_map = {"success": "PASS", "failure": "FAIL", "skipped": "SKIPPED",
                  "cancelled": "CANCELLED"}
    for wf_id, p in pipelines.items():
        for run in p["runs"]:
            for job in jobs[run["id"]]:
                jb = base_job(job["name"])
                ann_left = len(annotations.get(job["id"], []))
                for st in job.get("steps") or []:
                    key = (wf_id, jb, st["name"])
                    when = ts(st.get("completed_at") or st.get("started_at"))
                    if key not in check_ids or st.get("conclusion") not in status_map or not when:
                        continue
                    res = status_map[st["conclusion"]]
                    failed_rows = 0 if res == "PASS" else ""   # skipped/cancelled never ran
                    if res == "FAIL" and ann_left:     # job annotations go to its first failed check
                        failed_rows, ann_left = ann_left, 0
                    ran = "" if res == "SKIPPED" else seconds(st.get("started_at"),
                                                              st.get("completed_at"))
                    T["check_result"].append({"ResultStatus": res, "FailedRows": failed_rows,
                                              "ObservedValue": ran, "CheckedAt": when,
                                              "CheckID": check_ids[key], "PipelineID": wf_id,
                                              "RunNo": run["run_number"]})
    for i, row in enumerate(T["check_result"], 1):
        row["ResultID"] = i

    # ---- 8. INCIDENT: one per streak of failures on the default branch.
    # Feature and Dependabot branches are left out: their failures are routine
    # work in progress, and abandoned branches would leave incidents open forever.
    for wf_id, p in pipelines.items():
        pname = f"{p['repo']['name']}/{p['wf']['name']}"
        main_runs = sorted((r for r in p["runs"] if r["status"] == "completed"
                            and r.get("head_branch") == p["repo"]["default_branch"]),
                           key=lambda r: r.get("run_started_at") or r["created_at"])
        if main_runs:
            open_inc = None
            for run in main_runs:
                status = (run["conclusion"] or "").upper()
                if status in FAILED:
                    if open_inc:      # still the same incident
                        continue
                    failed_step, failed_job = None, None
                    for job in jobs[run["id"]]:
                        for st in job.get("steps") or []:
                            if st.get("conclusion") == "failure":
                                failed_step, failed_job = st["name"], job
                                break
                        if failed_step:
                            break
                        if job["conclusion"] == "failure" and not failed_job:
                            failed_job = job
                    stype = classify_step(failed_step) if failed_step else None
                    security = stype == "VALIDATE" and classify_check(failed_step)[0] == "SECURITY"
                    if not jobs[run["id"]]:
                        itype = "CONFIGURATION_ERROR"
                    elif status == "TIMED_OUT":
                        itype = "TIMEOUT"
                    elif stype == "VALIDATE":
                        itype = "DATA_QUALITY"
                    elif stype == "LOAD":
                        itype = "DEPLOYMENT_FAILURE"
                    else:
                        itype = "EXECUTION_FAILURE"
                    critical = security or re.search(r"deploy|release|pages|production", pname, re.I)
                    sev = "HIGH" if critical else "MEDIUM"
                    desc = f"{failed_step or (failed_job and failed_job['name']) or 'Workflow'} failed"
                    anns = annotations.get(failed_job["id"], []) if failed_job else []
                    if anns and not security:   # never copy secret-scan output
                        msg = " ".join((anns[0].get("message") or "").split())[:160]
                        if msg:
                            desc += f": {msg}"
                    open_inc = {"IncidentType": itype, "Severity": sev, "Status": "OPEN",
                                "OpenedAt": run_end.get(run["id"]) or ts(run["created_at"]),
                                "ResolvedAt": "", "Description": desc,
                                "PipelineID": wf_id, "RunNo": run["run_number"]}
                    T["incident"].append(open_inc)
                elif status == "SUCCESS" and open_inc:
                    open_inc["Status"] = "RESOLVED"
                    open_inc["ResolvedAt"] = run_end.get(run["id"]) or ts(run["updated_at"])
                    open_inc = None
    T["incident"].sort(key=lambda r: r["OpenedAt"])
    for i, row in enumerate(T["incident"], 1):
        row["IncidentID"] = i

    # ---- 9. write CSVs -------------------------------------------------
    columns = {
        "pipeline": ["PipelineID", "PipelineName", "Status", "Description"],
        "pipeline_step": ["StepID", "StepName", "StepType", "StepOrder", "Description", "PipelineID"],
        "pipeline_run": ["RunNo", "PipelineID", "StartTime", "EndTime", "RunStatus", "RowsProcessed"],
        "data_source": ["SourceID", "SourceName", "SourceType", "SourceLocation", "SourceStatus"],
        "dataset": ["DatasetID", "DatasetName", "DataFormat", "StorageLocation", "SourceID"],
        "uses_data": ["PipelineID", "DatasetID", "DataRole"],
        "dataset_dependency": ["UpstreamDatasetID", "DownstreamDatasetID"],
        "quality_check": ["CheckID", "CheckName", "CheckType", "Severity", "Description", "DatasetID"],
        "check_result": ["ResultID", "ResultStatus", "FailedRows", "ObservedValue", "CheckedAt",
                         "CheckID", "PipelineID", "RunNo"],
        "incident": ["IncidentID", "IncidentType", "Severity", "Status", "OpenedAt", "ResolvedAt",
                     "Description", "PipelineID", "RunNo"],
    }
    os.makedirs(args.out, exist_ok=True)
    print()
    for name, cols in columns.items():
        path = os.path.join(args.out, f"{name}.csv")
        with open(path, "w", newline="", encoding="utf-8") as f:
            w = csv.DictWriter(f, fieldnames=cols)
            w.writeheader()
            w.writerows(T[name])
        print(f"{path}: {len(T[name])} rows")

    # Values to allow in CHECK constraints
    print("\nDistinct values (for CHECK constraints):")
    for rel, col in [("pipeline", "Status"), ("pipeline_step", "StepType"),
                     ("pipeline_run", "RunStatus"), ("data_source", "SourceType"),
                     ("data_source", "SourceStatus"), ("uses_data", "DataRole"),
                     ("quality_check", "CheckType"), ("quality_check", "Severity"),
                     ("check_result", "ResultStatus"), ("incident", "IncidentType"),
                     ("incident", "Severity"), ("incident", "Status")]:
        vals = sorted({str(r[col]) for r in T[rel]})
        print(f"  {rel}.{col}: {', '.join(vals)}")


if __name__ == "__main__":
    main()
