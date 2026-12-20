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
import threading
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


_SUBMIT_LIMIT_ERRORS = re.compile(
    r"AssocMaxSubmitJobLimit|AssocGrpSubmitJobsLimit|QOSMaxSubmitJobPerUserLimit|"
    r"QOSMaxSubmitJobPerAccountLimit|QOSGrpSubmitJobsLimit|"
    r"Job violates accounting/QOS policy",
    re.IGNORECASE,
)
# Anything else without a job id (controller busy, socket timeout, ...): retry a few times.
MAX_OTHER_RETRIES = 10
RETRY_DELAY = 240


def run_task(task, jobid_bins, queue):
    """Runs in its own thread: `sbatch --wait` blocks until the whole array has finished, so the
    thread ends when the bin's results are complete. Resubmits while Slurm refuses the array.
    """
    try:
        other_failures = 0
        while True:
            result = subprocess.run(
                task.batch_cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )
            output = result.stdout or ""
            with open(task.logpath, "a") as logfile:
                logfile.write(
                    f"--- sbatch exit code {result.returncode} ---\n{output}\n"
                )
            # A job id means the array was accepted and --wait waited for it; a non-zero exit code
            # then only reports that some array task failed, which the run results show.
            jobid_matched = re.search(r"Submitted batch job (\d+)", output)
            if jobid_matched:
                jobid_bins[task.bin_id] = jobid_matched.group(1)
                logging.debug(
                    f"bin {task.bin_id}: array {jobid_matched.group(1)} finished"
                )
                return
            if _SUBMIT_LIMIT_ERRORS.search(output):
                logging.info(
                    f"bin {task.bin_id}: submit limit reached, retrying in {RETRY_DELAY}s"
                )
            else:
                other_failures += 1
                if other_failures > MAX_OTHER_RETRIES:
                    logging.error(
                        f"bin {task.bin_id}: sbatch failed {other_failures} times, giving up:\n{output}"
                    )
                    return
                logging.warning(
                    f"bin {task.bin_id}: sbatch failed (attempt {other_failures}), retrying:\n{output}"
                )
            time.sleep(RETRY_DELAY)
    except Exception as e:
        logging.error(f"bin {task.bin_id}: {e}")
    finally:
        queue.task_done()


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
            if next_task.size >= self.config.max_job_queue_length * 0.9:
                raise ValueError(
                    f"Array of {next_task.size} tasks exceeds 90% of the submit limit "
                    f"{self.config.max_job_queue_length} ({self.config.limit_source}); "
                    "use a smaller aggregation factor"
                )
            # Only a courtesy to the scheduler: a thread whose submission is refused anyway retries.
            while (next_task.size + self.estimate_current_task_queue()) >= (
                self.config.max_job_queue_length * 0.9
            ):
                time.sleep(RETRY_DELAY)
            threading.Thread(
                target=run_task, args=(next_task, jobid_bins, self.slurm_tasks)
            ).start()
        logging.info("All tasks submitted, waiting for completion")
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
                max_job_count = int(value.strip())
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
