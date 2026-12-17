import asyncio
import codecs
import json
import logging
import os
import pickle
import tempfile
from datetime import datetime
from multiprocessing import freeze_support
from pathlib import Path
from typing import Optional, Tuple

import click

from cdisc_rules_engine.config import config
from cdisc_rules_engine.enums.dataformat_types import DataFormatTypes
from cdisc_rules_engine.enums.default_file_paths import DefaultFilePaths
from cdisc_rules_engine.enums.progress_parameter_options import ProgressParameterOptions
from cdisc_rules_engine.enums.report_types import ReportTypes
from cdisc_rules_engine.exceptions.custom_exceptions import DatabaseConnectionError
from cdisc_rules_engine.models.external_dictionaries_container import (
    DictionaryTypes,
    ExternalDictionariesContainer,
)
from cdisc_rules_engine.models.sql_external_dictionaries_container import SqlExternalDictionariesContainer
from cdisc_rules_engine.constants.rule_constants import MAX_ERRORS_PER_DATASET
from cdisc_rules_engine.models.validation_args import Validation_args
from cdisc_rules_engine.readers.codelist_reader import CodelistReader
from cdisc_rules_engine.services.cache.cache_populator_service import CachePopulator
from cdisc_rules_engine.services.cache.cache_service_factory import CacheServiceFactory
from cdisc_rules_engine.services.cdisc_library_service import CDISCLibraryService
from cdisc_rules_engine.utilities.utils import (
    generate_report_filename,
    get_rules_cache_key,
)
from scripts.compare_runtime_analysis import compare_runtime_analysis
from scripts.list_dataset_metadata_handler import list_dataset_metadata_handler
from scripts.run_sql_validation import run_sql_validation
from scripts.run_validation import run_validation
from scripts.sql_list_dataset_metadata_handler import sql_list_dataset_metadata_handler
from version import __version__

SQL_DATA_FORMATS = {DataFormatTypes.XPT.value, DataFormatTypes.SAS7BDAT.value}


def valid_data_file(
    data_path: list, sql_engine: bool = False, filetype: Optional[str] = None
) -> Tuple[list, set, list]:
    known_formats = {format.value for format in DataFormatTypes}
    allowed_formats = SQL_DATA_FORMATS if sql_engine else known_formats
    data_path = [file for file in data_path if not os.path.basename(file).startswith("._")]
    if filetype:
        data_path = [file for file in data_path if os.path.splitext(file)[1][1:].upper() == filetype.upper()]
    found_formats = set()
    file_list = []
    unsupported = []
    for file in data_path:
        file_extension = os.path.splitext(file)[1][1:].upper()
        if file_extension in allowed_formats:
            found_formats.add(file_extension)
            file_list.append(file)
        elif file_extension in known_formats:
            unsupported.append(file)
    if len(found_formats) > 1 and not sql_engine:
        return [], found_formats, unsupported
    return file_list, found_formats, unsupported


def validate_encoding(_ctx, _param, value):
    if value is None:
        return None
    try:
        is_text = getattr(codecs.lookup(value), "_is_text_encoding", True)
    except LookupError:
        is_text = False
    if not is_text:
        raise click.BadParameter(f"Unsupported encoding '{value}' (e.g. utf-8, cp932, shift_jis, latin-1).")
    return value


# characters Windows doesn't allow in file names; '/' and '\' would also point to another folder
FORBIDDEN_TAG_CHARACTERS = '<>:"/\\|?*'


def validate_custom_run_tag(_ctx, _param, value: Optional[str]) -> Optional[str]:
    # the tag goes into file names, so it must be valid in a file name on any OS, checked before any rule runs
    if value is not None and (
        not value.strip() or any(char in FORBIDDEN_TAG_CHARACTERS or ord(char) < 32 for char in value)
    ):
        raise click.BadParameter(
            f"must be non-empty and can't contain control characters or any of {' '.join(FORBIDDEN_TAG_CHARACTERS)}"
        )
    return value


@click.group(context_settings={"token_normalize_func": lambda token: token.replace("_", "-")})
def cli():
    pass


@click.command()
@click.option(
    "-ca",
    "--cache",
    default=DefaultFilePaths.CACHE.value,
    help="Relative path to cache files containing pre loaded metadata and rules",
)
@click.option(
    "-ps",
    "--pool-size",
    default=10,
    type=int,
    help="Number of parallel processes for validation",
)
@click.option(
    "-d",
    "--data",
    required=False,
    help="Path to directory containing data files",
)
@click.option(
    "-ft",
    "--filetype",
    default=None,
    type=click.Choice([data_format.lower() for data_format in sorted(SQL_DATA_FORMATS)], case_sensitive=False),
    help="Only validate dataset files with this extension, e.g. when the data directory holds both XPT and SAS7BDAT",
)
@click.option(
    "-dp",
    "--dataset-path",
    required=False,
    multiple=True,
    help="Absolute path to dataset file",
)
@click.option(
    "-l",
    "--log-level",
    default="disabled",
    type=click.Choice(["info", "debug", "error", "critical", "disabled", "warn"]),
    help="Sets log level for engine logs, logs are disabled by default",
)
@click.option(
    "-rt",
    "--report-template",
    default=DefaultFilePaths.EXCEL_TEMPLATE_FILE.value,
    help="File path of report template to use for excel output",
)
@click.option(
    "-s",
    "--standard",
    required=True,
    default=None,
    help="CDISC standard to validate against",
)
@click.option(
    "-v",
    "--version",
    required=True,
    default=None,
    help="Standard version to validate against",
)
@click.option(
    "-ss",
    "--substandard",
    default=None,
    help="CDISC Substandard to validate against",
)
@click.option(
    "-ct",
    "--controlled-terminology-package",
    multiple=True,
    help=("Controlled terminology package to validate against, " "can provide more than one"),
)
@click.option(
    "-o",
    "--output",
    default=None,
    help="Report output file destination",
)
@click.option(
    "-crt",
    "--custom-run-tag",
    default=None,
    callback=validate_custom_run_tag,
    help=(
        "Tag to add to the run's default output file names, "
        "e.g. 'mStudy1' gives CORE-Report_mStudy1_<timestamp>. Ignored when --output is given."
    ),
)
@click.option(
    "-of",
    "--output-format",
    multiple=True,
    default=[ReportTypes.XLSX.value],
    type=click.Choice(ReportTypes.values(), case_sensitive=False),
    help="Output file format",
)
@click.option(
    "-rr",
    "--raw-report",
    default=False,
    show_default=True,
    is_flag=True,
    help=(
        "Report in a raw format as it is generated by the engine. "
        "This flag must be used only with --output-format JSON."
    ),
)
@click.option(
    "-dv",
    "--define-version",
    type=click.Choice(["2-1", "2-0", "2.0", "2.1"]),
    help="Define-XML version used for validation",
)
@click.option("--whodrug", help="Path to directory with WHODrug dictionary files")
@click.option("--meddra", help="Path to directory with MedDRA dictionary files")
@click.option("--loinc", help="Path to directory with LOINC dictionary files")
@click.option("--medrt", help="Path to directory with MEDRT dictionary files")
@click.option("--unii", help="Path to directory with UNII dictionary files")
@click.option("--snomed-version", help="Version of snomed to use. Only used with --cdisc.")
@click.option(
    "--snomed-url",
    help="The Base URL of snomed to use. Defaults to snowstorm test instance. Only used with --cdisc.",
    default="https://snowstorm.snomedtools.org/snowstorm/snomed-ct/",
)
@click.option("--snomed-edition", help="Edition of snomed to use. Only used with --cdisc.")
@click.option(
    "--snomed",
    help=(
        "Path to directory with SNOMED dictionary files. Only used by the SQL engine, "
        "which reads the edition and version from the file names."
    ),
)
@click.option(
    "--rules",
    "-r",
    multiple=True,
    help="specify rule core ID ex. CORE-000001. Can be specified multiple times",
)
@click.option(
    "--exclude-rules",
    "-er",
    multiple=True,
    help="Specify rule core ID to exclude, ex. CORE-000001. Can be specified multiple times",
)
@click.option(
    "--local-rules",
    "-lr",
    required=False,
    type=click.Path(exists=True, readable=True, resolve_path=True),
    help=("path to a local rule file or to a directory of local rules."),
)
@click.option(
    "--custom-standard",
    "-cs",
    required=False,
    is_flag=True,
    default=False,
    help=("flag to run a validation using a custom_standard from the cache"),
)
@click.option(
    "-p",
    "--progress",
    default=ProgressParameterOptions.BAR.value,
    type=click.Choice(ProgressParameterOptions.values()),
    help=(
        "Defines how to display the validation progress. "
        'By default a progress bar like "[████████████████████████████--------]   78%"'
        "is printed."
    ),
)
@click.option("-dxp", "--define-xml-path", required=False, help="Path to Define-XML")
@click.option("-stf", "--stf-file-path", required=False, help="Path to STF file")
@click.option(
    "-vx",
    "--validate-xml",
    default="y",
    help="Enable XML validation (default 'y' to enable, otherwise disable)",
)
@click.option(
    "--cdisc",
    is_flag=True,
    default=False,
    help="Flag to run validation using the CDISC (pandas) engine instead of the default SQL engine",
)
@click.option(
    "-ns",
    "--sql-namespace",
    default="uid",
    help="A prefix for all tables in the database when using the SQL engine",
)
@click.option(
    "-mem",
    "--in-memory-postgres",
    is_flag=True,
    default=False,
    help=(
        "Run validation using an in-memory Postgres instance. "
        "Used automatically when no DATABASE_* settings are found in the environment or .env file."
    ),
)
@click.option(
    "--collapse-duplicate-issues",
    is_flag=True,
    default=False,
    help=(
        "When a rule's message applies to every record in a dataset, collapse those rows in the Excel report "
        "into a single row with the record numbers shown as a range (e.g. '1-500'), instead of one row per record."
    ),
)
@click.option(
    "--max-errors-per-dataset",
    type=click.IntRange(min=1),
    default=MAX_ERRORS_PER_DATASET,
    show_default=True,
    help=(
        "The most issues a rule reports per dataset (per source file of a split dataset), with the message "
        "saying how many there were in total. SQL engine only."
    ),
)
@click.option(
    "-ra",
    "--runtime-analysis",
    is_flag=True,
    default=False,
    help=(
        "Write each rule's execution time, in milliseconds, to a CSV file next to the report, "
        "named <report>.runtime.csv. Compare two of these files with the compare-runtime-analysis command."
    ),
)
@click.pass_context
def validate(  # noqa: C901
    ctx,
    cache: str,
    pool_size: int,
    data: str,
    filetype: str,
    dataset_path: Tuple[str],
    log_level: str,
    report_template: str,
    standard: str,
    version: str,
    substandard: str,
    controlled_terminology_package: Tuple[str],
    output: str,
    output_format: Tuple[str],
    raw_report: bool,
    define_version: str,
    whodrug: str,
    meddra: str,
    loinc: str,
    medrt: str,
    unii: str,
    snomed_version: str,
    snomed_edition: str,
    snomed_url: str,
    snomed: str,
    rules: Tuple[str],
    exclude_rules: Tuple[str],
    local_rules: str,
    custom_standard: bool,
    progress: str,
    define_xml_path: str,
    stf_file_path: str,
    validate_xml: str,
    cdisc: bool,
    sql_namespace: str,
    in_memory_postgres: bool,
    collapse_duplicate_issues: bool,
    max_errors_per_dataset: int,
    custom_run_tag: Optional[str],
    runtime_analysis: bool,
):
    """
    Validate data using CDISC Rules Engine

    Example:

    python core.py validate -s sdtmig -v 3-4 -d /path/to/datasets
    """

    # Validate conditional options
    logger = logging.getLogger("validator")
    sql_engine = not cdisc

    if cdisc:
        if in_memory_postgres:
            logger.warning("Flag --in-memory-postgres is ignored when --cdisc is used")
        if snomed:
            logger.warning("Argument --snomed is only used by the SQL engine and is ignored when --cdisc is used")
    else:
        snomed_api_options = [
            f"--{name.replace('_', '-')}"
            for name in ("snomed_version", "snomed_edition", "snomed_url")
            if ctx.get_parameter_source(name) != click.core.ParameterSource.DEFAULT
        ]
        if snomed_api_options:
            logger.warning(
                f"{', '.join(snomed_api_options)} only apply to the CDISC engine (--cdisc) and are ignored. "
                "The SQL engine reads SNOMED from the files passed with --snomed."
            )
        if not in_memory_postgres and not any(
            os.getenv(var)
            for var in ("DATABASE_HOST", "DATABASE_PORT", "DATABASE_NAME", "DATABASE_USER", "DATABASE_PASSWORD")
        ):
            logger.warning(
                "No DATABASE_* settings found in the environment or .env file, "
                "using an in-memory Postgres instance instead"
            )
            in_memory_postgres = True

    if raw_report is True:
        if not (len(output_format) == 1 and output_format[0] == ReportTypes.JSON.value):
            logger.error("Flag --raw-report can be used only when --output-format is JSON")
            ctx.exit(1)

    if rules and exclude_rules:
        logger.error("Arguments --rules and --exclude-rules cannot be used together")
        ctx.exit(1)

    if output is None:
        output = generate_report_filename(datetime.now().isoformat(), custom_run_tag)
    elif custom_run_tag:
        logger.warning("Argument --custom-run-tag is ignored when --output is given")
    # named after the report, so it is stored next to it and carries the same tag and timestamp
    runtime_analysis_path = f"{output}.runtime.csv" if runtime_analysis else None

    cache_path: str = os.path.join(os.path.dirname(__file__), cache)

    # an unknown package would otherwise load as empty and silently pass the CT checks
    # names are matched exactly as get_library_metadata_from_cache does (os.path.isfile ignores case on macOS/Windows)
    cache_files = next(os.walk(cache_path), (None, None, []))[2]
    ct_packages = {
        file_name.split(".")[0] for file_name in cache_files if CodelistReader.FILENAME_PATTERN.match(file_name)
    }
    unknown_ct = sorted(set(controlled_terminology_package) - ct_packages)
    if unknown_ct:
        cached = {file_name.split(".")[0] for file_name in cache_files if "ct-" in file_name}
        unsupported = [package for package in unknown_ct if package in cached]
        missing = [package for package in unknown_ct if package not in cached]
        if unsupported:
            logger.error(
                f"Controlled terminology package(s) not supported: {', '.join(unsupported)}. "
                "Only SDTM and ADaM packages (sdtmct-*, adamct-*) can be used."
            )
        if missing:
            logger.error(
                f"Controlled terminology package(s) not found in the cache: {', '.join(missing)}. "
                "Run `python core.py list-ct` to see the available packages."
            )
        ctx.exit(1)

    dict_container = SqlExternalDictionariesContainer if sql_engine else ExternalDictionariesContainer
    external_dictionaries = dict_container(
        {
            DictionaryTypes.UNII.value: unii,
            DictionaryTypes.MEDRT.value: medrt,
            DictionaryTypes.MEDDRA.value: meddra,
            DictionaryTypes.WHODRUG.value: whodrug,
            DictionaryTypes.LOINC.value: loinc,
            DictionaryTypes.SNOMED.value: (
                snomed
                if sql_engine
                else {
                    "edition": snomed_edition,
                    "version": snomed_version,
                    "base_url": snomed_url,
                }
            ),
        }
    )
    if data:
        if dataset_path:
            logger.error("Argument --dataset-path cannot be used together with argument --data")
            ctx.exit(1)
        candidate_paths = [str(Path(data).joinpath(fn)) for fn in os.listdir(data)]
    elif dataset_path:
        candidate_paths = list(dataset_path)
    else:
        logger.error("You must pass one of the following arguments: --dataset-path, --data")
        # no need to define dataset_paths here, the program execution will stop
        ctx.exit(1)
    dataset_paths, found_formats, unsupported_paths = valid_data_file(
        candidate_paths, sql_engine=sql_engine, filetype=filetype
    )
    if unsupported_paths:
        logger.warning(
            "Skipping files the SQL engine can't read (it reads XPT and SAS7BDAT): "
            + ", ".join(sorted(Path(path).name for path in unsupported_paths))
        )
    if len(found_formats) > 1 and not sql_engine:
        logger.error(
            f"The dataset files are in more than one format ({', '.join(sorted(found_formats))}). "
            "Mixed formats are supported only for SQL engine runs and only for XPT + SAS7BDAT files."
        )
        ctx.exit(1)
    if not dataset_paths:
        logger.error(
            "No dataset files to validate"
            + (f" with the extension .{filetype.lower()}" if filetype else "")
            + (". The SQL engine reads XPT and SAS7BDAT files." if sql_engine else ".")
        )
        ctx.exit(1)
    validate_xml_bool = True if validate_xml.lower() in ("y", "yes") else False
    args = Validation_args(
        cache_path,
        pool_size,
        dataset_paths,
        log_level,
        report_template,
        standard,
        version,
        substandard,
        set(controlled_terminology_package),  # avoiding duplicates
        output,
        set(output_format),  # avoiding duplicates
        raw_report,
        define_version,
        external_dictionaries,
        rules,
        local_rules,
        custom_standard,
        progress,
        define_xml_path,
        stf_file_path,
        validate_xml_bool,
        sql_namespace,
        collapse_duplicate_issues,
        max_errors_per_dataset,
        exclude_rules,
        runtime_analysis_path,
    )
    if sql_engine:
        try:
            run_sql_validation(args, in_memory_postgres=in_memory_postgres)
        except DatabaseConnectionError as e:
            logger.error(e.message)
            ctx.exit(1)
    else:
        run_validation(args)


@click.command()
@click.option(
    "-c",
    "--cache-path",
    default=DefaultFilePaths.CACHE.value,
    help="Relative path to cache files containing pre loaded metadata and rules",
)
@click.option(
    "--apikey",
    envvar="CDISC_LIBRARY_API_KEY",
    help=(
        "CDISC Library api key. Can be provided in the environment variable CDISC_LIBRARY_API_KEY. "
        "Only needed to download the latest data from CDISC Library, not to manage custom rules and standards."
    ),
)
@click.option(
    "-crd",
    "--custom-rules-directory",
    help=("Relative path to directory containing local rules in yaml or JSON formats" "to be added to the cache. "),
)
@click.option(
    "-cr",
    "--custom-rule",
    multiple=True,
    help=("Relative path to rule file in yaml or JSON formats" "to be added to the cache. "),
)
@click.option(
    "-rcr",
    "--remove-custom-rules",
    help=(
        "Remove rules from the cache. Can be a single rule ID, a comma-separated list of IDs, "
        "or 'ALL' to remove all custom rules."
    ),
)
@click.option(
    "-ucr",
    "--update-custom-rule",
    help=("Relative path to rule file in yaml or JSON formats" "Rule will be updated in cache with this file. "),
)
@click.option(
    "-cs",
    "--custom-standard",
    help=(
        "Relative path to JSON file containing custom standard details."
        "Will update the standard if it already exists."
    ),
)
@click.option(
    "-cse",
    "--custom-standard-encoding",
    callback=validate_encoding,
    help=(
        "Encoding of the --custom-standard JSON file, e.g. cp932. "
        "Defaults to UTF-8 (with or without BOM), then the system encoding."
    ),
)
@click.option(
    "-rcs",
    "--remove-custom-standard",
    help=("removes a custom standard and version from the cache. "),
    multiple=True,
)
@click.pass_context
def update_cache(
    ctx: click.Context,
    cache_path: str,
    apikey: str,
    custom_rules_directory: str,
    custom_rule: str,
    remove_custom_rules: str,
    update_custom_rule: str,
    custom_standard: str,
    custom_standard_encoding: str,
    remove_custom_standard: str,
):
    if custom_standard_encoding and not custom_standard:
        raise click.UsageError("--custom-standard-encoding requires --custom-standard.")
    cache = CacheServiceFactory(config).get_cache_service()
    library_service = CDISCLibraryService(apikey, cache)
    cache_populator = CachePopulator(
        cache,
        library_service,
        custom_rules_directory,
        custom_rule,
        remove_custom_rules,
        update_custom_rule,
        custom_standard,
        remove_custom_standard,
        cache_path,
        custom_standards_encoding=custom_standard_encoding,
    )
    if custom_rule or custom_rules_directory:
        cache_populator.add_custom_rules()
    elif remove_custom_rules:
        cache_populator.remove_custom_rules_from_cache()
    elif update_custom_rule:
        cache_populator.update_custom_rule_in_cache()
    elif custom_standard:
        cache_populator.add_custom_standard_to_cache()
    elif remove_custom_standard:
        cache_populator.remove_custom_standards_from_cache()
    else:
        if not apikey:
            raise click.UsageError("Missing option '--apikey' (or the CDISC_LIBRARY_API_KEY environment variable).")
        report = asyncio.run(cache_populator.update_cache())
        print(report.summary())
        if not report.succeeded:
            ctx.exit(1)
        return

    print("Cache updated successfully")


def load_rules_cache_file(cache_path: str, file_name: str, custom: bool) -> dict:
    path = os.path.join(cache_path, file_name)
    if custom and os.path.isdir(cache_path) and not os.path.exists(path):
        return {}
    with open(path, "rb") as f:
        return pickle.load(f)


@click.command()
@click.option(
    "-c",
    "--cache-path",
    default=DefaultFilePaths.CACHE.value,
    help="Relative path to cache files containing pre loaded metadata and rules",
)
@click.option("-s", "--standard", required=False, help="CDISC standard to get rules for")
@click.option("-v", "--version", required=False, help="Standard version to get rules for")
@click.option(
    "-ss",
    "--substandard",
    required=False,
    default=None,
    help="CDISC substandard to get rules for. Any of SDTM, SEND, ADaM, CDASH",
)
@click.option(
    "-cr",
    "--custom-rules",
    is_flag=True,
    default=False,
    required=False,
    help="flag to list custom rules in the cache",
)
@click.option(
    "-r",
    "--rule-id",
    required=False,
    help="Rule ID to get rule for.",
    multiple=True,
)
@click.pass_context
def list_rules(
    ctx: click.Context,
    cache_path: str,
    standard: str,
    version: str,
    substandard: str,
    custom_rules: bool,
    rule_id: str,
):
    # Load all rules
    if custom_rules:
        rules_file = DefaultFilePaths.CUSTOM_RULES_CACHE_FILE.value
        dict_file = DefaultFilePaths.CUSTOM_RULES_DICTIONARY.value
    else:
        rules_file = DefaultFilePaths.RULES_CACHE_FILE.value
        dict_file = DefaultFilePaths.RULES_DICTIONARY.value
    rules_data = load_rules_cache_file(cache_path, rules_file, custom_rules)
    rules_dict = load_rules_cache_file(cache_path, dict_file, custom_rules)
    rules = []
    if rule_id:
        for id in rule_id:
            if id in rules_data:
                rules.append(rules_data[id])
    elif standard and version:
        key_prefix = get_rules_cache_key(standard, version.replace(".", "-"), substandard)
        if key_prefix in rules_dict:
            rule_ids = rules_dict[key_prefix]
            for rid in rule_ids:
                if rid in rules_data:
                    rules.append(rules_data[rid])
    else:
        # Print all rules
        rules = list(rules_data.values())
    print(json.dumps(rules, indent=4))


@click.command()
@click.option(
    "-c",
    "--cache-path",
    default=DefaultFilePaths.CACHE.value,
    help="Relative path to cache files containing pre loaded metadata and rules",
)
@click.option(
    "-o",
    "--custom",
    is_flag=True,
    default=False,
    help="Flag to list all custom standards and versions in the cache",
)
@click.pass_context
def list_rule_sets(ctx: click.Context, cache_path: str, custom: bool):
    """Lists all standards and versions for which rules are available."""
    if custom:
        rules_file = DefaultFilePaths.CUSTOM_RULES_DICTIONARY.value
    else:
        rules_file = DefaultFilePaths.RULES_DICTIONARY.value
    rules_data = load_rules_cache_file(cache_path, rules_file, custom)

    rule_sets = {}
    for key in rules_data.keys():
        if "/" in key:
            parts = key.split("/")
            standard = parts[0]
            version = parts[1]
            substandard = parts[2] if len(parts) > 2 else None
            if substandard:
                version_key = f"{version}/{substandard}"
            else:
                version_key = version
            if standard not in rule_sets:
                rule_sets[standard] = set()
            rule_sets[standard].add(version_key)

    for standard in sorted(rule_sets.keys()):
        versions = sorted(rule_sets[standard])
        for version in versions:
            print(f"{standard.upper()}, {version}")


@click.command()
@click.option(
    "-dp",
    "--dataset-path",
    required=True,
    multiple=True,
)
@click.option(
    "--cdisc",
    is_flag=True,
    default=False,
    help=(
        "Flag to read dataset metadata with the CDISC (pandas) engine instead of the default SQL engine. "
        "The SQL engine supports XPT and SAS7BDAT."
    ),
)
@click.pass_context
def list_dataset_metadata(ctx: click.Context, dataset_path: Tuple[str], cdisc: bool):
    """
    Command that lists metadata of given datasets.

    Example:

    python core.py list-dataset-metadata -dp path/to/ae.xpt -dp path/to/ex.xpt

    Prints a JSON list with the domain, filename, full_path, file_size,
    label and modification_date of each dataset.
    """
    handler = list_dataset_metadata_handler if cdisc else sql_list_dataset_metadata_handler
    print(json.dumps(handler(dataset_path), indent=4))


@click.command()
def version():
    print(__version__)


@click.command()
@click.option(
    "-c",
    "--cache-path",
    default=DefaultFilePaths.CACHE.value,
    help="Relative path to cache files containing pre loaded metadata and rules",
)
@click.option(
    "-s",
    "--subsets",
    help="CT package subset type. Ex: sdtmct. Multiple values allowed",
    required=False,
    multiple=True,
)
def list_ct(cache_path: str, subsets: Tuple[str]):
    """
    Command to list the ct packages available in the cache.
    """
    if subsets:
        subsets = set([subset.lower() for subset in subsets])

    for file in os.listdir(cache_path):
        file_prefix = file[0 : file.find("ct-") + 2]
        if file_prefix.endswith("ct") and (not subsets or file_prefix in subsets):
            print(os.path.splitext(file)[0])


@click.command()
def test_validate():
    """**Release Test** validate command for executable."""
    try:
        import os
        import sys

        from cdisc_rules_engine.enums.default_file_paths import DefaultFilePaths
        from cdisc_rules_engine.enums.progress_parameter_options import (
            ProgressParameterOptions,
        )
        from cdisc_rules_engine.enums.report_types import ReportTypes
        from cdisc_rules_engine.models.external_dictionaries_container import (
            ExternalDictionariesContainer,
        )
        from cdisc_rules_engine.models.validation_args import Validation_args

        base_path = os.path.join("tests", "resources", "datasets")
        ts_path = os.path.join(base_path, "TS.json")
        ae_path = os.path.join(base_path, "ae.xpt")
        if not all(os.path.exists(path) for path in [ts_path, ae_path]):
            raise FileNotFoundError("Test datasets not found in tests/resources/datasets")

        with tempfile.TemporaryDirectory() as temp_dir:
            cache_path = DefaultFilePaths.CACHE.value
            pool_size = 10
            log_level = "disabled"
            report_template = DefaultFilePaths.EXCEL_TEMPLATE_FILE.value
            standard = "sdtmig"
            version = "3.4"
            substandard = None
            controlled_terminology_package = set()
            json_output = os.path.join(temp_dir, "json_validation_output")
            xpt_output = os.path.join(temp_dir, "xpt_validation_output")
            output_format = {ReportTypes.XLSX.value}
            raw_report = False
            define_version = None
            external_dictionaries = ExternalDictionariesContainer({})
            rules = []
            local_rules = None
            custom_standard = False
            progress = ProgressParameterOptions.BAR.value
            define_xml_path = None
            stf_file_path = None
            validate_xml = False
            json_output = os.path.join(temp_dir, "json_validation_output")
            xpt_output = os.path.join(temp_dir, "xpt_validation_output")
            sql_namespace = None

            json_args = Validation_args(
                cache_path,
                pool_size,
                [ts_path],
                log_level,
                report_template,
                standard,
                version,
                substandard,
                controlled_terminology_package,
                json_output,
                output_format,
                raw_report,
                define_version,
                external_dictionaries,
                rules,
                local_rules,
                custom_standard,
                progress,
                define_xml_path,
                stf_file_path,
                validate_xml,
                sql_namespace,
            )

            xpt_args = Validation_args(
                cache_path,
                pool_size,
                [ae_path],
                log_level,
                report_template,
                standard,
                version,
                substandard,
                controlled_terminology_package,
                xpt_output,
                output_format,
                raw_report,
                define_version,
                external_dictionaries,
                rules,
                local_rules,
                custom_standard,
                progress,
                define_xml_path,
                stf_file_path,
                validate_xml,
                sql_namespace,
            )

            run_validation(json_args)
            print("JSON validation completed successfully!")

            run_validation(xpt_args)
            print("XPT validation completed successfully!")
        print("All validation tests completed successfully!")
        sys.exit(0)
    except Exception as e:
        print(f"Validation test failed: {str(e)}")
        sys.exit(1)


cli.add_command(test_validate)
cli.add_command(validate)
cli.add_command(update_cache)
cli.add_command(list_rules)
cli.add_command(list_rule_sets)
cli.add_command(list_dataset_metadata)
cli.add_command(version)
cli.add_command(list_ct)
cli.add_command(compare_runtime_analysis)

if __name__ == "__main__":
    freeze_support()
    cli()
