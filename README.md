<p>
  <a href="https://www.cdisc.org"><img align="right" src=".github/assets/core_logo.png" alt="CDISC CORE Open Rules Engine" width="120"></a>
  <a href="https://www.verisian.com"><img src=".github/assets/verisian_logo.svg" alt="Verisian" width="240"></a>
</p>

# cdisc-rules-engine (Verisian fork)

[![Python 3.12](https://img.shields.io/badge/python-3.12-blue.svg)](https://www.python.org/downloads/release/python-31210/) [![Latest release](https://img.shields.io/github/v/release/verisianHQ/cdisc-rules-engine)](https://github.com/verisianHQ/cdisc-rules-engine/releases/latest)

This is Verisian's version ("fork") of the open source CDISC Rules Engine (CORE), a tool designed for validating clinical trial data against data standards. It runs the rules with an engine built on a PostgreSQL database.

The engine, and the rules it runs, are developed separately:

- **Standards**: the engine is built to support the SDTM and ADaM standards, i.e. validating data against the SDTM Implementation Guide (SDTMIG) and the ADaM Implementation Guide (ADaMIG).
- **Rules**: the rules are written and tested in the [core-contributor](https://github.com/verisianHQ/core-contributor) repository, which is their source of truth. The rules included in this repository come from there.
  - **SDTM**: the rules for SDTMIG 3.2, 3.3 and 3.4 are complete. They implement the CDISC [SDTM and SDTMIG Conformance Rules v2.0](https://www.cdisc.org/standards/foundational/sdtmig/sdtm-and-sdtmig-conformance-rules-v2-0) and the [FDA Business Rules v1.5](https://www.fda.gov/industry/fda-data-standards-advisory-board/study-data-standards-resources).
  - **ADaM**: the rules, based on the CDISC [ADaM Conformance Rules v5.0](https://www.cdisc.org/standards/foundational/adam/adam-conformance-rules-v5-0), are in development and will be released soon. Until then, a validation against ADaMIG (`-s adamig`) finds no rules to run.
  - **Define-XML**: the rules validating the Define-XML are also in development.

The engine is designed to support submissions of up to about 2.5 GB, though for best results datasets no larger than 1.5 GB are recommended. You can try larger submissions, but we cannot guarantee performance given the open source nature of the project. For production-sized submissions, Verisian offers a comprehensive submission analysis platform, which includes a fully integrated and hosted version of the CORE engine.

To learn more about Verisian, visit [Verisian's website](https://www.verisian.com).

To learn more about CDISC, visit the official [CDISC Website](https://www.cdisc.org/).

> [!TIP]
> Are you writing or testing rules? You don't need to set up this repository yourself: follow the [core-contributor](https://github.com/verisianHQ/core-contributor) guide instead, which installs and runs this engine for you.

## Contents

- [Quick start](#quick-start)
- [Before you start](#before-you-start)
  - [System requirements](#system-requirements)
- [Installation](#installation)
  - [1. Download the repository](#1-download-the-repository)
  - [2. Create a virtual environment](#2-create-a-virtual-environment)
  - [3. Install the requirements](#3-install-the-requirements)
  - [4. Choose a database](#4-choose-a-database)
  - [5. Add your CDISC Library API key (optional)](#5-add-your-cdisc-library-api-key-optional)
- [Running a validation](#running-a-validation)
  - [Validate a folder](#validate-a-folder)
  - [Validate specific datasets or rules](#validate-specific-datasets-or-rules)
  - [External dictionaries](#external-dictionaries)
  - [Validation options](#validation-options)
- [Understanding the report](#understanding-the-report)
- [Updating the cache](#updating-the-cache)
- [Other commands](#other-commands)
- [Custom standards and rules](#custom-standards-and-rules)
- [Troubleshooting](#troubleshooting)
- [Development](#development)
- [Submit an issue](#submit-an-issue)

## Quick start

> [!IMPORTANT]
> The engine needs **Python 3.12** exactly: it doesn't work with Python 3.11 or older, or with 3.13 or newer. The newest Python offered on python.org's download page is a later version, so install 3.12 as described in [Before you start](#before-you-start).

If you already have Python 3.12 and Git installed, these commands install the engine and validate a folder of datasets (each step is explained in [Installation](#installation)):

**Mac / Linux**

```bash
git clone --branch v1.0.0 https://github.com/verisianHQ/cdisc-rules-engine
cd cdisc-rules-engine
python3.12 -m venv venv
source ./venv/bin/activate
python -m pip install -r requirements.txt
python core.py validate -s sdtmig -v 3-4 -d path/to/datasets
```

**Windows (PowerShell)**

```powershell
git clone --branch v1.0.0 https://github.com/verisianHQ/cdisc-rules-engine
cd cdisc-rules-engine
py -3.12 -m venv venv
.\venv\Scripts\Activate
python -m pip install -r requirements.txt
python core.py validate -s sdtmig -v 3-4 -d path\to\datasets
```

Replace `path/to/datasets` with the folder holding your study's dataset files: `.xpt` or `.sas7bdat` files, one per dataset, named after the dataset (e.g. `ae.xpt`, `dm.xpt`, `suppae.xpt`). See [Running a validation](#running-a-validation) for how to name and organise them.

The report is written to the folder you ran the command from, as an Excel file named `CORE-Report-<date and time>.xlsx`.

## Before you start

The engine has no graphical interface: you run it by typing commands in a terminal (on Windows, PowerShell; on Mac, the Terminal app; or the terminal built into VSCode, for instance). Unless stated otherwise, every command below must be run from the folder of this repository (the `cdisc-rules-engine` folder created in [step 1](#1-download-the-repository)). Use `cd <path>` to move to it.

You need:

- **Python 3.12** (not 3.13 or newer). Check your version with `python --version` (on Mac and Linux, `python3 --version`). If you don't have Python 3.12, install it from the [Python 3.12.10 download page](https://www.python.org/downloads/release/python-31210/), the last 3.12 release with installers. Under **Files** at the bottom of the page, choose:

  - Windows: **Windows installer (64-bit)** (`python-3.12.10-amd64.exe`). In the installer, tick "Add python.exe to PATH".
  - Mac: **macOS 64-bit universal2 installer** (`python-3.12.10-macos11.pkg`), which works on both Intel and Apple silicon Macs.
  - Linux: on Ubuntu 24.04 (recommended, see [System requirements](#system-requirements)), Python 3.12 is already installed as `python3`; add the virtual environment package with `sudo apt install python3.12-venv`. On Red Hat Enterprise Linux 9, Rocky Linux 9 or AlmaLinux 9, run `sudo dnf install python3.12`. On other distributions, install `python3.12` with the package manager, or use [`pyenv`](#2-create-a-virtual-environment) if it doesn't offer 3.12.

  You can keep other Python versions installed alongside it.

- **Git** (optional), to download the repository. You can get it from [git-scm.com](https://git-scm.com/downloads), or skip it and download the repository as a ZIP file instead (see [step 1](#1-download-the-repository)).

> [!NOTE]
> On Mac and Linux, if `python` is not found, use `python3` instead (e.g. `python3 core.py --help`). Once the virtual environment from [step 2](#2-create-a-virtual-environment) is active, `python` works on every system.

> [!NOTE]
> The Windows commands in this README are written for PowerShell. Most of them also work in Command Prompt, but some may need adjusting: if a command doesn't work in Command Prompt, try PowerShell instead.

### System requirements

- **Operating system**: 64-bit Windows 10 or later, macOS 11 or later, or Linux Ubuntu 24.04 LTS.
- **Memory (RAM)**: 8 GB minimum, 16 GB recommended for large studies. As a guide, a validation used at most about 1 GB on a typical study (31 datasets, 59 MB), and about 1.4 GB on a single lab dataset of 327,000 records (66 MB). Memory use grows with the size of the largest datasets, so submissions near the upper end of the supported size (about 2.5 GB in total) need more.
- **Disk space**: about 2 GB for the repository and its virtual environment, plus free space for the temporary database, which holds a copy of the datasets while a validation runs.

> [!WARNING]
> Validating very large datasets (e.g. lab or questionnaire datasets of several million records) can use most of your computer's memory, making it slow or unresponsive while the validation runs. Close other large programs first, or validate the largest datasets on their own with `-dp` (see [Validate specific datasets or rules](#validate-specific-datasets-or-rules)).

[↑ Back to top](#contents)

## Installation

These steps only need to be done once.

### 1. Download the repository

Download the latest release, which is the tested version of the engine:

**Without Git**: go to the [latest release](https://github.com/verisianHQ/cdisc-rules-engine/releases/latest), download **Source code (zip)** under **Assets**, unzip it where you want to install the engine, and `cd` into the unzipped folder (named after the version, e.g. `cdisc-rules-engine-1.0.0`).

**With Git**: in the terminal, navigate to the folder in which you want to install the engine, then clone (download) the release and move into it:

```bash
git clone --branch v1.0.0 https://github.com/verisianHQ/cdisc-rules-engine
cd cdisc-rules-engine
```

Git may print a message about a "detached HEAD": this is normal and can be ignored.

> [!NOTE]
> Avoid **Code** → **Download ZIP** on the repository page: it downloads the code still in development rather than the latest release.

### 2. Create a virtual environment

A "virtual environment" is a private copy of Python for this project, so that the packages the engine needs don't interfere with anything else on your computer.

1. **Create the virtual environment** (named `venv` here):

   Mac / Linux:

   ```bash
   python3.12 -m venv venv
   ```

   Windows:

   ```powershell
   py -3.12 -m venv venv
   ```

2. **Activate the virtual environment:**

   Mac / Linux:

   ```bash
   source ./venv/bin/activate
   ```

   Windows:

   ```powershell
   .\venv\Scripts\Activate
   ```

   When it is active, its name (`(venv)`) is shown in brackets at the start of the terminal line.

   To leave the virtual environment when you're done, type `deactivate` (on every system) or close the terminal.

> [!IMPORTANT]
> You need to activate the virtual environment again (step 2 only) every time you open a new terminal.

<details>
<summary>Alternative: using <code>pyenv</code> (Mac / Linux)</summary>

If you already use `pyenv` to manage several Python versions, you can use it instead of the steps above (this needs the `pyenv-virtualenv` plugin):

```bash
pyenv install 3.12.5
pyenv virtualenv 3.12.5 venv_cdisc
pyenv local venv_cdisc
```

This creates a virtual environment named `venv_cdisc` based on Python 3.12.5 and automatically activates it whenever you are in this folder.

</details>

### 3. Install the requirements

With the virtual environment active, run:

```bash
python -m pip install -r requirements.txt
```

### 4. Choose a database

The engine stores the data it validates in a PostgreSQL database while it runs. You don't need to install PostgreSQL yourself: choose one of these two options.

#### Option A: temporary database (simplest)

Nothing needs to be set up: when the engine finds no `DATABASE_*` settings (in the environment or in a `./.env` file), it creates a temporary database for each run and deletes it at the end. The engine calls this an "in-memory Postgres instance" in its messages and options. You can also force it with the `-mem` flag, e.g. after setting up Option B.

#### Option B: Docker

Use this if you run many validations or want the database to keep running between runs.

> [!WARNING]
> The engine treats the database given by the `DATABASE_*` settings as its own: at the start and end of every run, it **deletes the tables in that database's `public` schema**. Use a dedicated, empty database for the engine (the Docker setup below creates one), never one that holds other data. Run one validation at a time against it: two runs at once delete each other's tables, and both reports end up with `EXECUTION ERROR` for many rules.

1. Install and start the [Docker Desktop](https://www.docker.com/products/docker-desktop/) app.
2. Create the two required `.env` files by copying the example files and removing `.example` from the copy's name:
   - `./.env.example` → `./.env`
   - `./environment/local/.env.example` → `./environment/local/.env`
3. In `./environment/local/.env`, change `POSTGRES_DATA_DIR` to the folder where the database files should be stored (any empty folder on your computer).
4. The `DATABASE_*` variables in `./.env` tell the engine how to connect to the database and must match the `POSTGRES_*` values in `./environment/local/.env` (the example files already match, so you can leave them as they are).
5. Start the database, then go back to the root of the repository:

   ```bash
   cd ./environment/local
   docker compose up -d
   cd ../..
   ```

   The database keeps running in Docker Desktop until you stop it there.

6. From now on, the engine uses this database, because `./.env` contains the `DATABASE_*` settings. It must be running whenever you run a validation (or add `-mem` to use a temporary database instead).

### 5. Add your CDISC Library API key (optional)

The rules, controlled terminology and other standards metadata come with the repository, so you can skip this step to start with. You only need a CDISC Library API key to download the latest versions of them with [`update-cache`](#updating-the-cache).

To obtain an API key, please follow the instructions found here: <https://wiki.cdisc.org/display/LIBSUPRT/Getting+Started%3A+Access+to+CDISC+Library+API+using+API+Key+Authentication>. Please note it can take up to an hour after sign up to have an API key issued.

Store the key in the `./.env` file in the root of the repository (without quotation marks):

```
CDISC_LIBRARY_API_KEY=your-api-key
```

- **If you use Option B (Docker)**, `./.env` already exists: fill in the `CDISC_LIBRARY_API_KEY=` line at the bottom.
- **If you use Option A (temporary database)**, create a new, empty `./.env` file containing only the line above. Don't copy `./.env.example` for this: its `DATABASE_*` settings would make the engine look for the Docker database instead of creating a temporary one.

[↑ Back to top](#contents)

## Running a validation

Validations run on this fork's SQL engine by default, so no extra flag is needed. The engine validates XPT and SAS7BDAT files (different datasets can be in different formats in the same run); files in other formats, such as Dataset-JSON, are skipped with a warning.

> [!IMPORTANT]
> Check how the files in your data folder are named before you validate them, or the report can be wrong without any warning.
>
> **Name each dataset file after its dataset**, e.g. `ae.xpt`, `dm.xpt`, `suppae.xpt`, or for a split dataset the split name, e.g. `lbch.xpt` and `lbhe.xpt` (upper or lower case). The engine works out the domain from the first letters of the file name, not from the `DOMAIN` variable. A file named e.g. `study01_ae.xpt` is therefore not recognised as AE, and the AE rules are skipped for it without a warning, while `ae_final.xpt` or `ae_v2.xpt` is mistaken for a split AE dataset. Names containing spaces, hyphens or extra dots (e.g. `ae (1).xpt`, `ae-v2.xpt`) stop the validation with an error.
>
> **Keep only one copy of each dataset in the folder.** If a dataset is there as both `ae.xpt` and `ae.sas7bdat`, the engine loads both into the same dataset without a warning, so every record appears twice, and the report shows many false issues (e.g. duplicate sequence numbers) and misses others. If your folder holds both formats, add `-ft xpt` (or `-ft sas7bdat`) to validate only one of them. Also remove other copies, such as older versions saved in the same folder under a different name.

> [!NOTE]
> The `--cdisc` flag runs the validation with the pandas engine originally developed by CDISC, which is still included in this repository. This part of the engine is not maintained in this fork, so the rest of this documentation doesn't cover it. To validate with the pandas engine, use the upstream [CDISC Rules Engine repository](https://github.com/cdisc-org/cdisc-rules-engine) instead, where it is maintained.

### Validate a folder

To validate all the datasets in a folder using rules for SDTM-IG version 3.4, use the following command (the database is chosen as described in [Choose a database](#4-choose-a-database)):

```bash
python core.py validate -s sdtmig -v 3-4 -d path/to/datasets
```

By default the report is written to the folder you run the command from, as an Excel (XLSX) file named `CORE-Report-<date and time>`; use `-o` and `-of` to change this (see [Validation options](#validation-options)).

**_NOTE:_** The rules, controlled terminology and other standards metadata are read from the cache in `resources/cache`, which is included in the repository. To refresh it with the latest data from the CDISC Library, see [Updating the cache](#updating-the-cache).

### Validate specific datasets or rules

Use `-dp` (once per file) instead of `-d` to validate specific dataset files, and `-r` (once per rule) to run only some of the rules:

```bash
python core.py validate -s sdtmig -v 3-4 -dp path/to/ae.xpt -dp path/to/dm.xpt -r CORE-000001
```

To run a rule from a local file (e.g. one you are writing) instead of the rules in the cache, use `-lr` with the path to the rule file, or to a folder of rule files:

```bash
python core.py validate -s sdtmig -v 3-4 -dp path/to/ae.xpt -lr path/to/rule.yml
```

If the rule uses an external dictionary, add its folder too, e.g. `--meddra path/to/meddra` (see [External dictionaries](#external-dictionaries)).

**_NOTE:_** A local rule only runs if the standards listed under `Authorities` in the rule file include the standard and version given with `-s` and `-v`. Otherwise the engine skips it, and prints `No rules were found with the specified parameters` if no rule is left.

### External dictionaries

Some rules check values against external dictionaries such as MedDRA or WHODrug. **The engine does not include any dictionaries.** You need your own copy, saved in a folder on your computer, and you give the engine that folder's path with the matching option:

```bash
python core.py validate -s sdtmig -v 3-4 -d path/to/datasets --meddra path/to/meddra --whodrug path/to/whodrug
```

MedDRA and WHODrug need a licence. SNOMED CT needs a licence in some countries. LOINC, UNII and MED-RT can be downloaded free of charge. If you don't provide a dictionary, the rules that need it are reported as `SKIPPED` with a reason starting with `Not applicable: requires`; they are not counted as failures.

Each folder must hold the dictionary files as they come in the supplier's download, with these names. Other files in the folder are ignored.

| Option      | Files the folder must contain                                                                                                                                                                                                                                                                                                                                    |
| ----------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `--meddra`  | The ASCII files from the `MedAscii` folder of the MedDRA release: `meddra_release.asc` (required, gives the version) and the term files `soc.asc`, `hlgt.asc`, `hlt.asc`, `pt.asc` and `llt.asc`, all in lower case. A term file that is missing is skipped, but at least one is needed.                                                                         |
| `--whodrug` | A `Version` file whose first line gives the release, e.g. `WHODRUG Global C3 March 1, 2024`, and the files for its format. C3 format: `ATC`, `ThG` and `MP`. B3 format: `INA`, `DDA` and `DD`. Each file can end in `.txt` or `.csv` (upper or lower case), and be tab-delimited, comma-delimited or, for B3 `.txt` files, fixed-width.                          |
| `--loinc`   | `Loinc.csv`, either in the folder itself or in its `LoincTable` subfolder (as in the LOINC download). The version is read from the folder name (e.g. `Loinc_2.78`), or else from the `Loinc_<version>_DifferenceReport.pdf` file in the folder.                                                                                                                  |
| `--medrt`   | `MEDRT.txt` (the tab-delimited term list) and `MEDRT_Release_Notes.txt` (gives the version).                                                                                                                                                                                                                                                                     |
| `--unii`    | `UNII_Records_<date>.txt` from the FDA UNII download (e.g. `UNII_Records_22Jun2024.txt`). The date in the name is used as the version.                                                                                                                                                                                                                           |
| `--snomed`  | The RF2 **Full** release files, which can be in subfolders (e.g. point it at the unzipped release folder): `sct2_Description_Full-<language>_<edition>_<date>.txt` (required, e.g. `sct2_Description_Full-en_INT_20240101.txt`) and, optionally, the matching `sct2_TextDefinition_Full-…` file. The edition, language and version are read from the file names. |

### Validation options

Run `python core.py validate --help` to see the full list of validation options. The ones you are most likely to need are:

**What to validate**

| Option                     | Description                                                                                                                                    |
| -------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| `-d`, `--data`             | Path to a folder of dataset files.                                                                                                             |
| `-dp`, `--dataset-path`    | Path to a dataset file. Can be specified multiple times. Cannot be used together with `-d`.                                                    |
| `-ft`, `--filetype`        | `xpt` or `sas7bdat`. Only validate dataset files with this extension, e.g. when the data folder holds both.                                    |
| `-s`, `--standard`         | **Required.** CDISC standard to validate against, e.g. `sdtmig`.                                                                               |
| `-v`, `--version`          | **Required.** Standard version to validate against, e.g. `3-4` for SDTMIG 3.4 (`3.4` works too).                                               |
| `-ss`, `--substandard`     | Substandard to validate against. Required for TIG: one of `SDTM`, `SEND`, `ADaM`, `CDASH`.                                                     |
| `-cs`, `--custom-standard` | Use a custom standard named by `-s` and `-v` that has been added to the cache (see [Custom standards and rules](#custom-standards-and-rules)). |

**Rules**

| Option                   | Description                                                                                           |
| ------------------------ | ----------------------------------------------------------------------------------------------------- |
| `-r`, `--rules`          | Only run this rule, e.g. `CORE-000001`. Can be specified multiple times.                              |
| `-er`, `--exclude-rules` | Don't run this rule, e.g. `CORE-000001`. Can be specified multiple times. Cannot be used with `-r`.   |
| `-lr`, `--local-rules`   | Path to a local rule file (YAML or JSON), or to a folder of them, to run instead of the cached rules. |

**Additional inputs**

| Option                                                              | Description                                                                                                                                                                                                                                                                                        |
| ------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `-dxp`, `--define-xml-path`                                         | Path to the Define-XML file.                                                                                                                                                                                                                                                                       |
| `-dv`, `--define-version`                                           | Define-XML version: `2-1`, `2-0`, `2.1` or `2.0`.                                                                                                                                                                                                                                                  |
| `-stf`, `--stf-file-path`                                           | Path to the study tagging file (STF).                                                                                                                                                                                                                                                              |
| `-ct`, `--controlled-terminology-package`                           | Controlled terminology package to validate against, e.g. `sdtmct-2024-03-29` (see [`list-ct`](#list-ct)). Can be specified multiple times. With a Define-XML 2.1 file, the engine uses the CT listed in the define, and `-ct` can't be used. With a Define-XML 2.0 file, give at most one package. |
| `--meddra`, `--whodrug`, `--loinc`, `--medrt`, `--unii`, `--snomed` | Path to the folder holding the files of that external dictionary (see [External dictionaries](#external-dictionaries)).                                                                                                                                                                            |

**Report**

| Option                        | Description                                                                                                                                                                                                       |
| ----------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `-o`, `--output`              | Where to write the report, as a path ending in the file name, without the file extension. E.g. `-o reports/result` writes `result.xlsx` in the `reports` folder, relative to the folder you run the command from. |
| `-crt`, `--custom-run-tag`    | Tag to add to the default report name, e.g. `-crt mStudy1` writes `CORE-Report_mStudy1_<date and time>.xlsx`. Ignored when `-o` is given.                                                                         |
| `-of`, `--output-format`      | `XLSX` (default), `CSV` or `JSON`. Can be specified multiple times. CSV writes one row per variable of each issue (Rule ID, Dataset, Record, Variable, Value, Message).                                           |
| `-rr`, `--raw-report`         | Write the JSON report in the raw format generated by the engine. Can only be used with `-of JSON`.                                                                                                                |
| `-rt`, `--report-template`    | Path to the Excel template to use for the XLSX report.                                                                                                                                                            |
| `--max-errors-per-dataset`    | The most issues a rule reports per dataset (per source file of a split dataset), with the message saying how many there were in total. Default: `50000`.                                                          |
| `--collapse-duplicate-issues` | When a rule's message applies to every record in a dataset, collapse those rows in the Excel report into a single row with the record numbers shown as a range (e.g. `1-500`), instead of one row per record.     |
| `-ra`, `--runtime-analysis`   | Also write each rule's execution time to a CSV file next to the report, named `<report>.runtime.csv` (see [`compare-runtime-analysis`](#compare-runtime-analysis)).                                               |

**Display and database**

| Option                         | Description                                                                                                                                                                             |
| ------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `-p`, `--progress`             | How to display progress: `bar` (default, e.g. `[████████████--------] 78%`), `percents`, [`json`](#json-progress), `verbose_output` (prints rules as they are completed) or `disabled`. |
| `-l`, `--log-level`            | How much the engine logs (see [log levels](#log-levels) below). Disabled by default.                                                                                                    |
| `-mem`, `--in-memory-postgres` | Use a temporary database for this run, even if `DATABASE_*` settings are set (see [Choose a database](#4-choose-a-database)).                                                           |
| `-ns`, `--sql-namespace`       | The prefix used for the database tables (default `uid`).                                                                                                                                |
| `-ca`, `--cache`               | Path, relative to the repository, to the cache holding the rules and standards metadata (default `resources/cache`).                                                                    |

#### Log levels

- `debug` - Display all logs
- `info` - Display info, warnings, and error logs
- `warn` - Display warnings and errors
- `error` - Display only error logs
- `critical` - Display only critical error logs
- `disabled` - Disable engine logs (default)

#### JSON progress

`-p json` prints one JSON object per line to standard output for programs that show the engine's progress. Logs go to standard error. Each phase starts with `phase_start`, sends a `progress` event as each item finishes, and ends with `phase_end`. The phases, in order, are `load_dictionaries`, `load_codelists`, `load_datasets`, `validation` and `reporting`. A phase with nothing to do may be left out, or appear with a `total` of 0. `reporting` covers the XLSX report only. A final `summary` event replaces the closing text lines. Its `runtime_analysis` is the path of the CSV file written by `-ra`, or `null` without it.

```
{"type": "phase_start", "phase": "load_datasets", "total": 2}
{"type": "progress", "phase": "load_datasets", "current": 1, "total": 2, "percent": 50, "item": "ae.xpt"}
{"type": "progress", "phase": "load_datasets", "current": 2, "total": 2, "percent": 100, "item": "dm.xpt"}
{"type": "phase_end", "phase": "load_datasets"}
{"type": "phase_start", "phase": "validation", "total": 338}
{"type": "progress", "phase": "validation", "current": 1, "total": 338, "percent": 0, "item": "CORE-000001"}
...
{"type": "progress", "phase": "reporting", "current": 5, "total": 5, "percent": 100, "item": "Saving workbook to disk"}
{"type": "phase_end", "phase": "reporting"}
{"type": "summary", "validation_seconds": 0.7, "report_seconds": 0.2, "output": "CORE-Report-2026-12-10T10-00-00", "runtime_analysis": null, "missing_inputs_summary": null}
```

[↑ Back to top](#contents)

## Understanding the report

The Excel report has these tabs:

- **Conformance Details** - details of the run: when it ran, how long it took, the engine version, and the standard, CT, Define-XML and dictionary versions used.
- **Dataset Details** - the datasets that were validated, with their label, location, size and number of records.
- **Issue Summary** - the number of issues found, per dataset and rule message.
- **Issue Details** - one row per issue found.
- **Rules Report** - the run status of each rule selected for validation.

### Rule statuses

The possible rule run statuses in the Rules Report are:

- `EXECUTION ERROR` - The rule ran into an error and couldn't finish running on at least one dataset, or the rule itself is invalid (`Invalid rule structure`).
- `ISSUE REPORTED` - The rule ran and found issues, which are listed in the Issue Summary and Issue Details tabs.
- `SUCCESS` - The rule ran and found no issues.
- `SKIPPED` - The rule didn't run on any dataset. Either no dataset was in its scope (e.g. `Rule skipped - doesn't apply to domain`), or it needs an input that wasn't given (a define.xml with `-dxp`, a study tagging file with `-stf`, or an external dictionary such as `--meddra`), in which case the reason starts with `Not applicable: requires`.

A rule runs on each dataset separately, so its datasets can end up with different statuses. The rule then shows the highest-priority one: `EXECUTION ERROR` > `ISSUE REPORTED` > `SUCCESS` > `SKIPPED`.

### The Reason column

The `Reason` column within the Rules Report explains `SKIPPED` and `EXECUTION ERROR` rules, naming the affected datasets in brackets. Reasons are listed in this order:

1. Execution errors, e.g. `SQL operator execution error: ... (AE)`
2. Datasets where issues were reported, as `Issues reported (DM)`
3. Skips with a cause, such as a missing variable or a missing define.xml
4. Datasets out of the rule's scope, e.g. `Rule skipped - doesn't apply to domain (LB, QS)`. These are only shown for `SKIPPED` rules; next to an error they're left out.

A skip with a cause names the datasets it hit, unless it hit every one of several in-scope datasets (e.g. a define.xml missing for the whole study), in which case the list is left out because it would add nothing.

[↑ Back to top](#contents)

## Updating the cache

When running a validation, CORE uses the rules, controlled terminology, standards metadata, etc. stored in the cache (`resources/cache`), unless `-lr` is specified. To update the cache with the latest data from the CDISC Library, run:

```bash
python core.py update-cache
```

This needs a CDISC Library API key, stored in the `./.env` file as described in [step 5](#5-add-your-cdisc-library-api-key-optional) (or given with the `--apikey` option).

[↑ Back to top](#contents)

## Other commands

### version

Print the version of the engine:

```bash
python core.py version
```

### list-rules

List the published rules available in the cache:

- list all published rules:

  ```bash
  python core.py list-rules
  ```

- list rules for a standard:

  ```bash
  python core.py list-rules -s sdtmig -v 3-4
  ```

- list rules for an integrated standard (substandard: `SDTM`, `SEND`, `ADaM`, `CDASH`):

  ```bash
  python core.py list-rules -s tig -v 1-0 -ss SDTM
  ```

- list rules by ID:

  ```bash
  python core.py list-rules -r CORE-000351 -r CORE-000591
  ```

- list all custom rules:

  ```bash
  python core.py list-rules --custom-rules
  ```

- list custom rules for a custom standard:

  ```bash
  python core.py list-rules --custom-rules -s custom_standard -v 1-0
  ```

### list-rule-sets

List all standards and versions for which rules are available:

```bash
python core.py list-rule-sets
```

To list custom standards and versions instead:

```bash
python core.py list-rule-sets --custom
# or using the short form:
python core.py list-rule-sets -o
```

### list-ct

List the controlled terminology (CT) packages available in the cache, e.g. to find the name to give `-ct`:

```bash
python core.py list-ct
```

Add `-s sdtmct` (can be specified multiple times) to only list packages of one type.

### list-dataset-metadata

List the metadata (domain, filename, full path, file size, label, modification date) of the given datasets:

```bash
python core.py list-dataset-metadata -dp path/to/ae.xpt -dp path/to/ex.xpt
```

By default this uses the SQL engine, which reads XPT and SAS7BDAT. Add `--cdisc` to use the CDISC (pandas) engine for other formats such as Dataset-JSON.

### compare-runtime-analysis

Compare how long each rule took in two validation runs, e.g. to see how an engine change affects performance. Run the same study with the same rules before and after the change, with `-ra`:

```bash
python core.py validate -s sdtmig -v 3-4 -d path/to/datasets -crt myStudy_before -ra
# ...make the engine change...
python core.py validate -s sdtmig -v 3-4 -d path/to/datasets -crt myStudy_after -ra
```

Each run writes a CSV file next to its report, named after it, e.g. `CORE-Report_myStudy_before_<date and time>.runtime.csv`, with each rule's CORE ID and execution time in milliseconds. With `-o reports/result` it's `reports/result.runtime.csv`. Then compare the two files:

```bash
python core.py compare-runtime-analysis path/to/before.runtime.csv path/to/after.runtime.csv -pc 25 -mpr 1.5 -mr 0.5
```

- `-pc`, `--percentage-change`: **required.** Print the rules whose runtime in milliseconds went up or down by more than this percentage, e.g. 20.0s to 26.0s is +30% and 20.0s to 14.0s is -30%.
- `-mpr`, `--minimum-percentage-runtime`: leave out the rules that take less than this percentage of the total runtime in both runs, e.g. with `-mpr 1.5` a rule going from 0.2% to 0.4% isn't compared. Default: `0` (compare all rules).
- `-mr`, `--minimum-runtime`: leave out the rules that take less than this many seconds in both runs, e.g. with `-mr 0.5` a rule going from 0.1s to 0.3s isn't compared, but one going from 0.1s to 0.6s is. Default: `0` (compare all rules). Use it to skip the short rules whose percentage changes are mostly run-to-run noise. When both `-mpr` and `-mr` are given, a rule must pass both.

This prints the total runtime of both runs, then the rules whose runtime changed by more than `-pc`, largest change first, with their share of the total runtime in each run:

```
Total runtime: 412.3s -> 398.7s (-3%)
2 of 23 rules taking at least 1.5% of the total runtime and 0.5s in either run changed by more than 25%
CORE-000767 runtime: +30%, 20.6s -> 26.8s (5.00% -> 6.72% of total runtime)
CORE-000852 runtime: -30%, 13.6s -> 9.5s (3.30% -> 2.38% of total runtime)
```

Rules are compared on their own runtimes, not on their shares: if one rule got faster, the others' shares would grow even though their runtimes didn't change. As the runtimes themselves are compared, run both validations on the same machine, under a similar load.

Runtimes cover rule execution only, not data ingestion or report writing.

> All the commands that read the cache (`list-rules`, `list-rule-sets`, `list-ct`, `update-cache`) accept `-c` / `--cache-path` to use a cache other than `resources/cache`.

[↑ Back to top](#contents)

## Custom standards and rules

You can add your own rules to the cache, and group rules into your own "custom standards" to validate against. Custom rules are identified by their core ID (e.g. `COMPANY-000123` or `CUSTOM-000123`).

These commands don't need a CDISC Library API key.

> [!TIP]
> You don't have to add custom rules to the cache or attach them to a custom standard to run them: pass the folder (or file) holding your custom rules with `-lr` instead, as described in [Validate specific datasets or rules](#validate-specific-datasets-or-rules):
>
> ```bash
> python core.py validate -s sdtmig -v 3-4 -d path/to/datasets -lr path/to/custom_rules
> ```
>
> Each rule still needs to list the standard and version given with `-s` and `-v` under `Authorities`.

### Custom rules

- **Add custom rules**: Use the `--custom-rules-directory` or `-crd` flag to specify a directory containing local rules, or `--custom-rule` or `-cr` flag to specify a single rule file:

  ```bash
  python core.py update-cache --custom-rules-directory 'path/to/directory'
  python core.py update-cache --custom-rule 'path/to/rule.json' --custom-rule 'path/to/rule.yaml'
  ```

- **Update a custom rule**: Use the `--update-custom-rule` or `-ucr` flag to update an existing rule in the cache:

  ```bash
  python core.py update-cache --update-custom-rule 'path/to/updated_rule.yaml'
  ```

- **Remove custom rules**: Use the `--remove-custom-rules` or `-rcr` flag to remove rules from the cache. Can be a single rule ID, a comma-separated list of IDs, or ALL to remove all custom rules:

  ```bash
  python core.py update-cache --remove-custom-rules 'RULE_ID'
  python core.py update-cache --remove-custom-rules 'RULE_ID1,RULE_ID2,RULE_ID3'
  python core.py update-cache --remove-custom-rules ALL
  ```

### Custom standards

A custom standard maps a standard name and version to the list of rules to run for it. It can list both CDISC rules and your own custom rules, so you should first add your custom rules to the cache, then create a custom standard that references them.

- To add a custom standard, you need a JSON file with the following structure, listing as many rule IDs as you need:

  ```json
  {
    "standard_id/version": ["RULE_ID1", "RULE_ID2", "RULE_ID3"]
  }
  ```

  For example:

  ```json
  {
    "cust_standard/1-0": [
      "CUSTOM-000123",
      "CUSTOM-000456",
      "CUSTOM-001",
      "CUSTOM-002"
    ]
  }
  ```

- To add or update a custom standard, use:

  ```bash
  python core.py update-cache --custom-standard 'path/to/standard.json'
  ```

  The file is read as UTF-8 (with or without a BOM), falling back to the system encoding. If it was saved in another encoding, such as Shift-JIS, pass it with `--custom-standard-encoding` or `-cse`:

  ```bash
  python core.py update-cache --custom-standard 'path/to/standard.json' --custom-standard-encoding cp932
  ```

- To remove custom standards, use the `--remove-custom-standard` or `-rcs` flag:

  ```bash
  python core.py update-cache --remove-custom-standard 'mycustom/1-0'
  ```

- To validate against a custom standard, add the `-cs` flag to the validate command, with the custom standard's name and version as `-s` and `-v`:

  ```bash
  python core.py validate -cs -s cust_standard -v 1-0 -d path/to/datasets
  ```

  The engine uses the custom standard to look up which rules to apply from the cache. Custom standards which match CDISC standard names and versions can be used to get library metadata for the standard while still using custom rules. If a custom name does not match a CDISC standard, library metadata will not be populated. For example, this standard gets its metadata from SDTMIG version 3.4, but runs only the custom rules listed:

  ```json
  {
    "sdtmig/3-4": ["CUSTOM-000123", "CUSTOM-000456", "CUSTOM-001", "CUSTOM-002"]
  }
  ```

[↑ Back to top](#contents)

## Troubleshooting

<details>
<summary><code>python</code> is not found, or <code>python --version</code> shows the wrong version</summary>

On Mac and Linux, use `python3` (or `python3.12`) instead of `python`. On Windows, use `py -3.12`, or reinstall Python from the [Python 3.12.10 download page](https://www.python.org/downloads/release/python-31210/) with "Add python.exe to PATH" ticked. Once the [virtual environment](#2-create-a-virtual-environment) is active, `python` is always the right version.

</details>

<details>
<summary>Windows: "running scripts is disabled on this system" when activating the virtual environment</summary>

PowerShell blocks scripts by default. Allow them for your user by running this once, then activate the virtual environment again:

```powershell
Set-ExecutionPolicy -Scope CurrentUser RemoteSigned
```

</details>

<details>
<summary>"No module named ..." when running a command</summary>

The virtual environment is probably not active: [activate it](#2-create-a-virtual-environment) (its name should appear in brackets at the start of the terminal line) and try again. If it is active, install the requirements again with `python -m pip install -r requirements.txt`.

</details>

<details>
<summary>"No DATABASE_* settings found ... using an in-memory Postgres instance instead"</summary>

This is expected if you use [Option A](#option-a-temporary-database-simplest): the engine creates a temporary database for the run. If you meant to use the Docker database ([Option B](#option-b-docker)), check that `./.env` exists in the root of the repository and contains the `DATABASE_*` settings.

</details>

<details>
<summary>The engine can't connect to the database</summary>

If you use [Option B](#option-b-docker), check that Docker Desktop is running and that the database is started (run `docker compose up -d` from `./environment/local`), and that the `DATABASE_*` settings in `./.env` match the `POSTGRES_*` settings in `./environment/local/.env`. To run without Docker, add `-mem` to the command.

</details>

<details>
<summary><code>docker compose up</code> fails with "port is already allocated" or "container name is already in use"</summary>

Another database is already using port 5432, or a database container from an earlier set-up is still there. If it is an earlier CORE database, start it from Docker Desktop instead. Otherwise, choose another port (e.g. `5433`) for both `POSTGRES_PORT` in `./environment/local/.env` and `DATABASE_PORT` in `./.env`, and run `docker compose up -d` again.

</details>

<details>
<summary>"Skipping files the SQL engine can't read" or "No dataset files to validate"</summary>

The engine validates XPT and SAS7BDAT files only. Check that `-d` points to the folder holding your `.xpt` or `.sas7bdat` files, or that `-dp` points to such a file.

</details>

<details>
<summary>"Unknown value Class in ValueSet" when using a Define-XML 2.0 file</summary>

The engine expects the dataset classes in a Define-XML 2.0 file (the `def:Class` values) in upper case, e.g. `SPECIAL PURPOSE` or `TRIAL DESIGN`, not `Special Purpose`. Correct them in the define.xml and run the validation again.

</details>

<details>
<summary><code>update-cache</code> fails with "Missing option '--apikey'"</summary>

Add your CDISC Library API key to `./.env` as described in [step 5](#5-add-your-cdisc-library-api-key-optional), or give it with `--apikey`.

</details>

[↑ Back to top](#contents)

## Development

If you want to change the engine itself (code formatting, running the tests, building an executable or a package), see [DEVELOPMENT.md](DEVELOPMENT.md).

## Submit an issue

If you encounter any bugs, have feature requests, or need assistance, please submit an issue on our GitHub repository:

[https://github.com/verisianHQ/cdisc-rules-engine/issues](https://github.com/verisianHQ/cdisc-rules-engine/issues)

When submitting an issue, please include:

- A clear description of the problem or request
- Steps to reproduce the issue (for bugs)
- Your operating system and environment details
- Any relevant logs or error messages

[↑ Back to top](#contents)
