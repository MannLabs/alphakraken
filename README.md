![License](https://img.shields.io/badge/License-Apache-brightgreen)
[![unit tests](https://github.com/MannLabs/alphakraken/actions/workflows/branch-checks.yaml/badge.svg)](https://github.com/MannLabs/alphakraken/actions/workflows/branch-checks.yaml)
![Coverage](https://img.shields.io/endpoint?url=https%3A%2F%2Fraw.githubusercontent.com%2FMannLabs%2Falphakraken%2Fbadges%2Fcoverage.json)
![GitHub Release](https://img.shields.io/github/v/release/mannlabs/alphakraken?logoColor=green&color=brightgreen)
![Versions](https://img.shields.io/badge/python-3.13-brightgreen)
![Versions](https://img.shields.io/badge/Apache_Airflow-3.4.1-brightgreen)

# AlphaKraken

A robust and scalable pipeline for fully automated proteomics raw data analysis:
- registers every raw file acquired on a mass spectrometer
- copies it to a central file system (optionally also to cloud storage), with checksum verification
- purges copied files from the acquisition PC to free its disk
- runs any analysis software that has a command-line interface (CLI) and stores quality metrics in a database
- serves the results through a WebApp, a REST API and an MCP server, and sends alerts

<img src="docs/overview.svg" alt="overview" style="max-width: 600px;"/>

Currently supported:
- analysis software: [AlphaDIA](https://github.com/MannLabs/alphadia), the [MSQC-extractor](./src/msqc-extractor), and any other software that offers a CLI
- compute nodes: [Slurm](https://slurm.schedmd.com/documentation.html) cluster (`slurm`), Linux/Windows/macOS machine via SSH (`simple_ssh`),
the same with a [pueue](https://github.com/Nukesor/pueue) queue (`pueue_ssh`), Docker container on a pipeline node (`docker`), file based (experimental)
- instrument vendors: Thermo Fisher (`.raw` file), Bruker (`.d` folder), SCIEX (`.wiff` files)


Users find all required documentation in the AlphaKraken WebApp.
The documentation in [docs](docs/) is relevant only for developers and operators.
The terms used throughout are defined in [docs/terminology.md](docs/terminology.md).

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
To see the whole pipeline running without any setup (simulated instrument, quanting in a container),
start the [self-contained demo](misc/demo/README.md).

For local development and testing, this gets you started quickly:
```bash
git clone https://github.com/MannLabs/alphakraken.git && cd alphakraken
echo -e "AIRFLOW_UID=$(id -u)" > config/.env-airflow
ENV=local && export ENV=$ENV
./compose.sh --profile dbs up airflow-init
./compose.sh --profile local up --build -d
```
After startup, the Airflow UI runs on http://localhost:8080/ (default credentials: airflow/airflow), the Streamlit webapp on http://localhost:8501/ .
See [here](docs/development.md#local-testing) on how to test and develop the system locally.

See the [deployment.md](docs/deployment.md) for detailed instructions.


## Documentation Structure

For detailed information, please refer to the following documentation files:

- [deployment.md](docs/deployment.md) - Setup and deployment instructions
- [instruments.md](docs/instruments.md) - Adding and configuring instruments
- [development.md](docs/development.md) - Development setup and testing procedures
- [customization.md](docs/customization.md) - Adding metrics for new analysis software
- [maintenance.md](docs/maintenance.md) - Maintenance procedures and post-reboot instructions, common issues and solutions


## Customization
The `alphakraken.yaml` file offers some options regarding the behavior of the system,
`alerts.yaml` allows to customize the alerting behavior,
`timings.yaml` allows to customize the timings of the pipeline,
`software.yaml` defines the software types and how errors are found in their log files,
and `src/webapp/columns_config.yaml` allows to customize the columns and plots shown in the web application.

Currently, some customizations require changes to the source code.
However, many components (e.g. around quanting, metrics calculation) are already designed to be easily customizable,
cf. [customization.md](docs/customization.md).

---

## Citation

**Please cite:**

**AlphaKraken: a robust and scalable pipeline for fully automated proteomics raw data analysis**<br>
Magnus Schwörer, Patricia Skowronek, Michael Baggio Lorenz, Tim Heymann, Igor Paron, Max T. Strauss, Johannes B. Müller-Reif, Matthias Mann<br>
[bioRxiv (2026), doi: 10.64898/2026.12.21.775702](https://doi.org/10.64898/2026.12.21.775702)

---

## About

An open-source Python package of the AlphaX ecosystem from the [Mann Labs at the Max Planck Institute of Biochemistry](https://www.biochem.mpg.de/mann).

---

## License

AlphaKraken is developed by the [Mann Labs at the Max Planck Institute of Biochemistry](https://www.biochem.mpg.de/mann) and is freely available with an [Apache License](LICENSE.txt).
External Python packages have their own licenses, which can be consulted on their respective websites.

---
