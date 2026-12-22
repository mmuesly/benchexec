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

The 'contrib/slurm' folder contains two versions of running BenchExec on slurm.

# BenchExec Extension for Benchmarking via SLURM (Version A)

This Python script extends BenchExec, a benchmarking framework, to facilitate benchmarking via SLURM, optionally using a Singularity container.

In case of problems, please tag in an [issue](https://github.com/sosy-lab/benchexec/issues/new/choose): [Levente Bajczi](https://github.com/leventeBajczi) (@leventeBajczi).


Adding `--slurm` as a parameter to BenchExec triggers this version.

You find more details in the [slumexecutor.md file](slurmexecutor.md).


# BenchExec Extension for Worlkoad Distribution via SLURM (Version B) (also called SlurmExec)

BenchExec relies on RunExec and cgroups for precise measurement. While Version A tries to establish them inside the containers scheduled, SlurmExec (Version B) only reuses the BenchExec fronted for tool and benchmark definitions. Tools are directly executed in the container without any RunExec wrapper. That also why it established SlurmExec to make clear that BenchExecs precise cpu time limits are not honored. The SLURM resource limitations framework is used to restrict wall time, cores, and memory. CPU time is measured for the whole container rather than the tool itself.

Despite this change, the tools for defining benchmarks in BenchExec and postprocessing the run results work seamless. The same tables can be produced and all tool definitions from BenchExec are picked up.

Adding `--slurm-exec` as a parameter to BenchExec triggers this version.

You find more details in the [SlurmExec.md file](SlurmExec.md).
