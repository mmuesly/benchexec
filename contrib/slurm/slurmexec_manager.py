# This file is part of BenchExec, a framework for reliable benchmarking:
# https://github.com/sosy-lab/benchexec
#
# SPDX-FileCopyrightText: 2007-2020 Dirk Beyer <https://www.sosy-lab.org>
# SPDX-FileCopyrightText: 2026 Malte Mues <rsds.uni-wupertal.de>, Bergische Universität Wuppertal
#
# SPDX-License-Identifier: Apache-2.0

import logging
import os
import re
import subprocess
import time
from queue import Queue


class SlurmTask:
    def __init__(self, size, cmd, logpath, bin_id):
        self.size = size
        self.batch_cmd = cmd
        self.logpath = logpath
        self.bin_id = bin_id


class SlurmClusterConfig:
    def __init__(self, user, max_job_queue_length, max_array_size, limit_source=""):
        self.user = user
        self.max_job_queue_length = max_job_queue_length
        self.max_array_size = max_array_size
        self.limit_source = limit_source


def _limit(value):
    value = value.strip()
    return int(value) if value.isdigit() else None


def _run(cmd):
    try:
        return subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            timeout=60,
        ).stdout
    except (OSError, subprocess.SubprocessError) as e:
        logging.warning(f"{' '.join(cmd)} failed: {e}")
        return ""


# Slurm submission-limit errors that are normally transient.
_RETRYABLE_SUBMISSION_ERRORS = re.compile(
    r"\b(?:"
    r"AssocMaxSubmitJobLimit|"
    r"AssocGrpSubmitJobsLimit|"
    r"QOSMaxSubmitJobPerUserLimit|"
    r"QOSMaxSubmitJobPerAccountLimit"
    r")\b",
    re.IGNORECASE,
)

MAX_SUBMISSION_RETRIES = 10
INITIAL_RETRY_DELAY = 60
MAX_RETRY_DELAY = 600


def run_task(task, jobid_bins):
    """Submit one task. Return False only if Slurm asks us to retry."""
    sbatch_result = subprocess.run(
        task.batch_cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    output = sbatch_result.stdout or ""

    # Keep the output from each attempt for diagnosis.
    with open(task.logpath, "a") as logfile:
        logfile.write("\n--- Submission attempt ---\n")
        logfile.write(output)

    jobid_matched = re.search(r"Submitted batch job (\d+)", output)
    if sbatch_result.returncode == 0 and jobid_matched:
        jobid = jobid_matched.group(1)
        logging.debug(
            f"Analysing results for jobarray: {jobid} for bin: {task.bin_id}"
        )
        jobid_bins[task.bin_id] = jobid
        return True

    if _RETRYABLE_SUBMISSION_ERRORS.search(output):
        logging.warning(
            f"Slurm submission limit reached for task {task.bin_id}; "
            "the main task manager will retry submission"
        )
        return False

    raise RuntimeError(
        f"sbatch failed for task {task.bin_id} "
        f"(exit code {sbatch_result.returncode}):\n{output}"
    )


class SlurmTaskManager:
    def __init__(self):
        self.slurm_tasks = Queue()
        self.config = self.__analyze_slurm_config()

    def submit_tasks(self, task):
        self.slurm_tasks.put(task)

    def estimate_current_task_queue(self):
        # -h: no header, -r: one line per array task (a pending array is otherwise a single line
        # "123_[0-99]", although every array task counts against the submit limit)
        out = _run(["squeue", "-h", "-r", "-u", self.config.user, "-o", "%i"])
        return len([line for line in out.splitlines() if line.strip()])

    def run_tasks(self):
        jobid_bins = {}

        while not self.slurm_tasks.empty():
            next_task = self.slurm_tasks.get()
            logging.debug(f"Submitting task: {next_task}")

            try:
                if next_task.size >= self.config.max_job_queue_length * 0.9:
                    raise ValueError(
                        f"Array of {next_task.size} tasks exceeds 90% of the submit limit "
                        f"{self.config.max_job_queue_length} ({self.config.limit_source}); "
                        "use a smaller aggregation factor"
                    )

                attempt = 0
                while True:
                    # Recheck the live queue before every submission attempt.
                    while (next_task.size + self.estimate_current_task_queue()) >= (
                        self.config.max_job_queue_length * 0.9
                    ):
                        time.sleep(240)

                    if run_task(next_task, jobid_bins):
                        break

                    if attempt >= MAX_SUBMISSION_RETRIES:
                        raise RuntimeError(
                            f"Maximum submission retries exceeded for task "
                            f"{next_task.bin_id}"
                        )

                    delay = min(
                        INITIAL_RETRY_DELAY * (2 ** attempt),
                        MAX_RETRY_DELAY,
                    )
                    attempt += 1
                    logging.info(
                        f"Retrying task {next_task.bin_id} in {delay}s "
                        f"(retry {attempt}/{MAX_SUBMISSION_RETRIES})"
                    )
                    time.sleep(delay)
            finally:
                self.slurm_tasks.task_done()

        logging.info("All tasks submitted")
        self.slurm_tasks.join()
        return jobid_bins

    def __analyze_slurm_config(self):
        user = (
            os.popen("whoami").read().strip()
        )  # Defines the slurm user for sheduling tasks
        res = SlurmClusterConfig(user, -1, -1)
        max_job_count = None
        for line in os.popen("scontrol show config"):
            key, _, value = line.partition("=")
            if key.strip() == "MaxJobCount":
                sa = int(value.strip())
            if key.strip() == "MaxArraySize":
                res.max_array_size = int(value.strip())
        assert (
            res.max_array_size > -1
        ), "Could not determine max size of an array for this cluster."

        # The limit that matters for one user is the smallest of: the cluster-wide MaxJobCount, the
        # MaxSubmitJobs/GrpSubmitJobs of the user's associations, and MaxSubmitJobsPerUser/GrpSubmitJobs
        # of the QOS the jobs run under. An environment variable overrides everything (clusters without
        # accounting, or a self-imposed limit).
        candidates = []
        if max_job_count is not None:
            candidates.append((max_job_count, "MaxJobCount (scontrol show config)"))
        qos_names = set()
        assoc = _run(
            [
                "sacctmgr",
                "-nP",
                "show",
                "assoc",
                "where",
                f"user={user}",
                "format=account,partition,qos,maxsubmit,grpsubmit",
            ]
        )
        for row in assoc.splitlines():
            fields = row.split("|")
            if len(fields) < 5:
                continue
            account, partition, qos, maxsubmit, grpsubmit = fields[:5]
            if "gpu" in partition:
                continue
            qos_names.update(q for q in qos.split(",") if q)
            for value, what in (
                (maxsubmit, "MaxSubmitJobs"),
                (grpsubmit, "GrpSubmitJobs"),
            ):
                limit = _limit(value)
                if limit is not None:
                    candidates.append(
                        (limit, f"{what} of association {account}/{partition or '*'}")
                    )
        if os.environ.get("SLURMEXEC_QOS"):
            qos_names = {os.environ["SLURMEXEC_QOS"]}
        if qos_names:
            qos = _run(
                ["sacctmgr", "-nP", "show", "qos", "format=name,maxsubmitpu,grpsubmit"]
            )
            for row in qos.splitlines():
                fields = row.split("|")
                if len(fields) < 3 or fields[0] not in qos_names:
                    continue
                for value, what in (
                    (fields[1], "MaxSubmitJobsPerUser"),
                    (fields[2], "GrpSubmitJobs"),
                ):
                    limit = _limit(value)
                    if limit is not None:
                        candidates.append((limit, f"{what} of QOS {fields[0]}"))
        override = os.environ.get("SLURMEXEC_MAX_SUBMIT")
        if override:
            candidates = [(int(override), "SLURMEXEC_MAX_SUBMIT")]
        assert candidates, (
            "Could not determine the maximal number of jobs this user may submit; "
            "set SLURMEXEC_MAX_SUBMIT."
        )
        res.max_job_queue_length, res.limit_source = min(candidates)
        logging.info(
            f"Submission limit: {res.max_job_queue_length} jobs ({res.limit_source}); "
            f"max array size {res.max_array_size}"
        )
        return res
