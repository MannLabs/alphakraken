![License](https://img.shields.io/badge/License-Apache-brightgreen)
[![unit tests](https://github.com/MannLabs/alphakraken/actions/workflows/branch-checks.yaml/badge.svg)](https://github.com/MannLabs/alphakraken/actions/workflows/branch-checks.yaml)
![Coverage](https://github.com/MannLabs/alphakraken/blob/main/misc/coverage.svg)
![GitHub Release](https://img.shields.io/github/v/release/mannlabs/alphakraken?logoColor=green&color=brightgreen)
![Versions](https://img.shields.io/badge/python-3.13-brightgreen)
![Versions](https://img.shields.io/badge/Apache_Airflow-3.3.2-brightgreen)

# AlphaKraken

A robust and scalable pipeline for fully automated proteomics raw data analysis:
- registers every raw file acquired on a mass spectrometer
- copies it to a central file system (optionally also to cloud storage), with checksum verification
- purges copied files from the acquisition PC to free its disk
- runs any analysis software that has a command-line interface (CLI) and stores quality metrics in a database
- serves the results through a web application, a REST API and an MCP server, and sends alerts

<img src="docs/overview.jpg" alt="overview" style="max-width: 600px;"/>

Currently supported:
- analysis software: [AlphaDIA](https://github.com/MannLabs/alphadia), the [MSQC-extractor](./msqc-extractor), and any other software that offers a CLI
- compute nodes: [Slurm](https://slurm.schedmd.com/documentation.html) cluster (`slurm`), Linux/Windows/macOS machine via SSH (`simple_ssh`),
the same with a [pueue](https://github.com/Nukesor/pueue) queue (`pueue_ssh`), Docker container on a pipeline node (`docker`), file based (experimental)
- instrument vendors: Thermo Fisher (`.raw` file), Bruker (`.d` folder), SCIEX (`.wiff` files)


Users find all required documentation in the AlphaKraken web application.
The documentation in [docs](docs/) is relevant only for developers and operators.

## Terminology

The documentation uses these terms. Identifiers in code and configuration partly differ, they are given in the last column.

| Term | Meaning | In code and configuration |
|---|---|---|
| user | acquires raw files, inspects metrics, manages projects and settings | |
| operator | accountable for setup, deployment and operation of the pipeline | |
| raw file | what the instrument produces per acquisition: a `.raw` file, `.wiff` files or a `.d` folder. Its name is its unique ID | |
| acquisition PC | PC attached to a mass spectrometer. It exposes its acquisition directory over the network, no pipeline software is installed on it | `instruments` in `alphakraken.yaml` |
| pipeline component | one Docker container of AlphaKraken | service in `docker-compose.yaml` |
| pipeline node | local PC, virtual machine or cloud instance that runs one or more pipeline components | |
| compute node | machine that runs the analysis jobs and accepts SSH connections, e.g. a Slurm cluster | `runners` in `alphakraken.yaml` |
| central file system | backed-up file system shared between pipeline nodes and compute nodes. Holds the copies of the raw files and the analysis results | `backup`, `output` mounts |
| project | defined by a user; a raw file is assigned to it by matching its name against the project IDs | |
| fallback project | takes the raw files that match no project | |
| settings | assigned to a project: analysis software, its input parameters, the metrics to compute, the compute resources | |
| analysis software, analysis job | software run on a single raw file, and one run of it on a compute node | `quanting`, `software` |
| metrics | quality metrics of one raw file, reported by the analysis software or computed from its results | `metrics_type` |
| business error | error the user resolves, e.g. a search engine failing on a blank sample. Shown as status of the raw file | |
| technical error | error the operator resolves, e.g. an interrupted file copy. Additionally shown as failed in the Airflow UI | |
| InstrumentWatcher | DAG: polls the acquisition directory, registers new raw files, assigns the project | `instrument_watcher` |
| AcquisitionHandler | DAG: waits for the end of the acquisition, computes checksums, copies the raw file to the central file system, verifies the copy | `acquisition_handler` |
| AcquisitionProcessor | DAG: collects the settings, starts and monitors the analysis jobs, computes and stores the metrics | `acquisition_processor` |
| FileRemover | DAG (optional): purges raw files from the acquisition PC after verifying the copy | `file_remover` |
| FileUploader | DAG (optional): uploads raw files to a cloud storage with an AWS S3 interface | `s3_uploader` |
| web application | Streamlit application for users | `webapp` |
| alerting server | sends alerts to users and operators | `monitoring` |

Two more DAGs exist: `file_mover` moves copied raw files to the `Backup` folder of the acquisition directory, from where the FileRemover purges them,
and `cluster_job_poller` (optional) collects the states of the jobs on a Slurm cluster.

## System Requirements

**Pipeline nodes**: at least one machine (local PC, virtual machine or cloud instance) with a recent Linux distribution, Docker, 16GB+ RAM and 4+ CPU cores,
with network access to the acquisition PCs, to the central file system and to the compute nodes.
The pipeline components can be distributed over several pipeline nodes or all run on one.

**Acquisition PCs**: expose the acquisition directory over the network. No software is installed on them.

**Compute nodes**: accept incoming SSH connections and have the analysis software installed.
A workload manager like Slurm or a simple queueing system like pueue is recommended.
Note: a Slurm cluster can be set up quite easily, cf. [here](https://github.com/SergioMEV/slurm-for-dummies).
Without compute nodes, the MSQC-extractor can run in a Docker container on a pipeline node.

**Central file system**: a backed-up file system that can be accessed from the pipeline nodes and the compute nodes.

**Network**: connections of at least 1 Gbit/s.


## Quick start
For the impatient:

```bash
git clone https://github.com/MannLabs/alphakraken.git && cd alphakraken
echo -e "AIRFLOW_UID=$(id -u)" > envs/.env-airflow
ENV=local && export ENV=$ENV
./compose.sh --profile dbs up airflow-init
./compose.sh --profile local up --build -d
```
After startup, the Airflow UI runs on http://localhost:8080/ (default credentials: airflow/airflow), the web application on http://localhost:8501/ .
See [here](docs/development.md#local-testing) on how to test the pipeline locally.

See the [deployment.md](docs/deployment.md) for detailed instructions.



## Documentation Structure

For detailed information, please refer to the following documentation files:

- [deployment.md](docs/deployment.md) - Setup and deployment instructions
- [instruments.md](docs/instruments.md) - Adding and configuring instruments
- [development.md](docs/development.md) - Development setup and testing procedures
- [customization.md](docs/customization.md) - Adding metrics for new analysis software
- [maintenance.md](docs/maintenance.md) - Maintenance procedures and post-reboot instructions, common issues and solutions


## Customization
The `alphakraken.yaml` file offers some options regarding the behavior of the pipeline,
and `webapp/columns_config.yaml` allows to customize the columns and plots shown in the web application.

Currently, other customizations require changes to the source code.
However, many components (e.g. around raw file analysis, metrics calculation) are already designed to be easily customizable,
cf. [customization.md](docs/customization.md).

---

## About

An open-source Python package of the AlphaX ecosystem from the [Mann Labs at the Max Planck Institute of Biochemistry](https://www.biochem.mpg.de/mann).

---

## License

AlphaKraken is developed by the [Mann Labs at the Max Planck Institute of Biochemistry](https://www.biochem.mpg.de/mann) and is freely available with an [Apache License](LICENSE.txt).
External Python packages have their own licenses, which can be consulted on their respective websites.

---
