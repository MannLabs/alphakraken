# Terminology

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
| WebApp | Streamlit application for users ("web application" in the manuscript) | `webapp` |
| alerting server | sends alerts to users and operators | `monitoring` |

Two more DAGs exist: `file_mover` moves copied raw files to the `Backup` folder of the acquisition directory, from where the FileRemover purges them,
and `cluster_job_poller` (optional) collects the states of the jobs on a Slurm cluster.
