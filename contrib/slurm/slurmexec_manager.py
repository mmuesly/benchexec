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
from queue import Queue


class SlurmTask:
    def __init__(self, size, cmd, logpath, bin_id):
        self.size = size
        self.batch_cmd = cmd
        self.logpath = logpath
        self.bin_id = bin_id


class SlurmClusterConfig:
    def __init__(self, user, max_job_queue_length, max_array_size):
        self.user = user
        self.max_job_queue_length = max_job_queue_length
        self.max_array_size = max_array_size


def run_task(task, jobid_bins, queue):
    try:
        with open(task.logpath, "w") as logfile:
            logging.debug(
                f"starting subprocess with logfile {logfile} and cwd {os.getcwd()}"
            )
            sbatch_result = subprocess.run(
                task.batch_cmd,
                stdout=logfile,
                stderr=subprocess.STDOUT,
            )
        jobid_pattern = re.compile(r"Submitted batch job (\d*)")
        with open(task.logpath) as logfile:
            for line in logfile:
                jobid_matched = jobid_pattern.search(line)
                if jobid_matched:
                    jobid = jobid_matched.group(1)
                    logging.debug(
                        f"Analysing results for jobarray: {jobid} for bin: {task.bin_id}"
                    )
                    jobid_bins[task.bin_id] = jobid
                    break
    except Exception as e:
        logging.warn(e)
    queue.task_done()


class SlurmTaskManager:
    def __init__(self):
        self.slurm_tasks = Queue()
        self.config = self.__analyze_slurm_config()

    def submit_tasks(self, task):
        self.slurm_tasks.put(task)

    def estimate_current_task_queue(self):
        count = int(
            os.popen(f"squeue -h -u {self.config.user} |wc -l").read().strip()
        )  # -h removes header, -u sets username
        return count

    # This method uses multithreading and will block while the HPC works once all tasks are queued.
    def run_tasks(self):
        jobid_bins = {}
        while not self.slurm_tasks.empty():
            next_task = self.slurm_tasks.get()
            logging.debug("Submitting task: {next_task}")
            while True:
                # We use 0.9 as a safty factor to avoid filling the complete queue. The current state is only a rough estimate on a dynamic system.
                if (next_task.size + self.estimate_current_task_queue()) < (
                    self.config.max_job_queue_length * 0.9
                ):
                    new_thread = threading.Thread(
                        target=run_task, args=(next_task, jobid_bins, self.slurm_tasks)
                    )
                    new_thread.start()
                    break
                else:
                    time.sleep(
                        120
                    )  # Allow the HPC system to clear some tasks from the queue for 120 seconds than try rescheduling
        logging.info("All tasks submitted waiting for completion")
        self.slurm_tasks.join()
        return jobid_bins

    def __analyze_slurm_config(self):
        user = (
            os.popen("whoami").read().strip()
        )  # Defines the slurm user for sheduling tasks
        res = SlurmClusterConfig(user, -1, -1)
        for line in os.popen("scontrol show config"):
            if line.startswith("MaxJobCount"):
                line = line.strip().replace("MaxJobCount             = ", "")
                res.max_job_queue_length = int(line)
            if line.startswith("MaxArraySize"):
                line = line.strip().replace("MaxArraySize            = ", "")
                res.max_array_size = int(line)
        assert (
            res.max_array_size > -1
        ), "Could not determine max size of an array for this cluster."
        assert (
            res.max_job_queue_length > -1
        ), "Could not determine the maixmal size of the job queue for this cluster."
        return res
