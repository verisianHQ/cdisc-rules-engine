import os

import pytest

from cdisc_rules_engine.enums.default_file_paths import DefaultFilePaths
from cdisc_rules_engine.exceptions.custom_exceptions import UnknownDomainError
from cdisc_rules_engine.models.validation_args import Validation_args
from cdisc_rules_engine.standards.sdtm_standards_context import SdtmStandardsContext
from scripts.script_utils import get_library_metadata_from_cache

CACHE = os.path.join(os.path.dirname(__file__), "..", "..", "..", DefaultFilePaths.CACHE.value)


def sdtm_context(version: str) -> SdtmStandardsContext:
    fields = {name: None for name in Validation_args._fields}
    args = Validation_args(
        **{**fields, "cache": CACHE, "standard": "SDTMIG", "version": version, "sql_namespace": "uid"}
    )
    return SdtmStandardsContext(get_library_metadata_from_cache(args))


@pytest.mark.parametrize("version", ["3.2", "3.3", "3.4"])
def test_supp_datasets_are_described_by_suppqual(version):
    context = sdtm_context(version)
    assert context.get_domain_metadata("SUPPAE")["name"] == "SUPPQUAL"
    assert [var["name"] for var in context.get_domain_variables("SUPPDM")][:3] == ["STUDYID", "RDOMAIN", "USUBJID"]


@pytest.mark.parametrize("version", ["3.2", "3.3", "3.4"])
@pytest.mark.parametrize("domain", ["SUPPAE", "TS", "RELREC"])
def test_model_variables_of_non_observation_datasets(version, domain):
    assert sdtm_context(version).get_model_variables(domain, None)


@pytest.mark.parametrize("version", ["3.3", "3.4"])
def test_unknown_domain_without_a_class_is_skipped(version):
    context = sdtm_context(version)
    with pytest.raises(UnknownDomainError):
        context.get_model_variables("DC", None)
    with pytest.raises(UnknownDomainError):
        context.get_variables_metadata_from_standard("DC", context.library_metadata, derived_class=None)
