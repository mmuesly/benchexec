<!--
This file is part of BenchExec, a framework for reliable benchmarking:
https://github.com/sosy-lab/benchexec

SPDX-FileCopyrightText: 2021 Dirk Beyer <https://www.sosy-lab.org>
SPDX-FileCopyrightText: 2024 Levente Bajczi
SPDX-FileCopyrightText: Critical Systems Research Group
SPDX-FileCopyrightText: Budapest University of Technology and Economics <https://www.ftsrg.mit.bme.hu>
SPDX-FileCopyrightText: 2026 Malte Mues, Reliable Software and Distributed Systems, University of Wuppertal <rsds.uni-wuppertal.de>

SPDX-License-Identifier: Apache-2.0
-->
# BenchExec Extension for executing Workloads via SLURM

At the core, the idea of BenchExec is to run software verifiers on isolated tasks and measure them as precisly as possible.
For developing software verifieres, the precise measurement part is not always required.
Sometimes just getting error traces or overall the final verdict and a check witness validation result is worth significant more than
the precise measurement.

Running a software verifier even on a few houndred tasks usually is a high load on a single machine.
SlurmExec helps to distribute these workload on HPC machines following the High-Throughput Compute (HTC) paradigm.
The goal is scheduling many independent tasks on the HPC cluster. At the core, SlurmExec takes every task in the task set definded using the benchexec frontend, takes the tool definition to get the command and than runs this command inside of an apptainer container.

The ressource definitions defined in BenchExec workloads are translated into the ressource boundaries of the container with one central limitation. CPU time cannot be restricted. The CPU time limits from BenchExec workload definitions are silently converted into wall time limits.

This results from the underlying SLURM architecture.

##  Running a workload

Assuming you have a 'task.xml' for a tool in '<tool_dir>' and all your files are in the folder '<workpath>' that you need inside the containers.
Moreover 'my_image.sif' is an apptainer image used for running the tool.

You could use the following command for executing SlurmExec:
'../benchexec/contrib/slurm-benchmark.py --slurm-exec --apptainer ./my_image.sif --scratchdir ./scratch_tmp --benchdefs_folder <workpath> --retry-killed 1 --aggregation-factor 250 --keep-generated-files --tool-directory <tool_dir> task.xml'

The '--slurm-exec' switch tells the script to use SlurmExec.
'--apptainer' defines the image used for the containers.
'--scrachtdir' defines where SlurmExec could write intermediate fiels and runlogs.
'--benchdefs_folder' defines the root folder of the working tree that should be in the container. (It is inspired by SV-COMP having a Bench-defs folder...)
'--retry-killed' defines how often SlurmExec should retry jobs that get killed by SLURM for any reason.
'--aggregation-factor' defines the array size used to partition the workload in the handover to SLURM, if the cluster does not require a smaller one. The concrete number making sense here depends a little on your environment. Anything below MaxArraySize on the cluster should work here.
'--keep-generated-files' keeps all SLURM workloads inthe scratch_tmp and also preserves the runlog per tool.
All other flags are from BenchExec. 


## Interaction with SLURM Limits

The SlurmExec script checks the max values for submitting tasks to the cluster. It chuncks the overall task set into small arrays and submits them one after another. This allows to feed all tasks to the SLURM cluster, even if the max limits for jobs per user are smaller than the overall task collection. All of this happens transient in the background while the jobs run.
