"""HEAL-Related is Y only for non-CTN studies that are not on the HEAL awards list."""
import sys
from pathlib import Path

import pandas as pd
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "mysql_tables_sync_lambda"))

from tables import study_summary as ss  # noqa: E402

# appl_id -> heal_funded, as read from the awards table
AWARDS = {"100": "1", "200": "0", "300": None}

STUDIES = {  # key: (appl_id, expected HEAL-Related)
    "HDP_FUNDED": ("100", "N"),
    "HDP_FLAG_0": ("200", "N"),
    "HDP_FLAG_NULL": ("300", "N"),
    "HDP_NOT_LISTED": ("400", "Y"),
}


@pytest.fixture
def summary(monkeypatch):
    tables = {
        "study_lookup_table": pd.DataFrame(
            [{"appl_id": a, "study_hdp_id": k, "study_most_recent_appl": a,
              "study_hdp_id_appl": a, "xstudy_id": str(i)}
             for i, (k, (a, _)) in enumerate(STUDIES.items())]),
        "awards": pd.DataFrame(
            [{"appl_id": a, "heal_funded": flag} for a, flag in AWARDS.items()]),
        "reporter": pd.DataFrame([{"appl_id": a, "proj_num": f"1R01-{a}"} for a, _ in STUDIES.values()]),
        "progress_tracker": pd.DataFrame(
            [{"hdp_id": "CTN-0001", "appl_id": None, "project_num": "CTN-0001",
              "project_title": "A CTN protocol", "investigators_name": None}]),
        "pi_emails": pd.DataFrame(columns=["appl_id", "pi_email"]),
        "research_networks": pd.DataFrame(columns=["appl_id", "res_net"]),
        "engagement_flags": pd.DataFrame(columns=["appl_id", "do_not_engage", "checklist_exempt_all"]),
        "po_emails": pd.DataFrame(columns=["appl_id", "po_email"]),
    }

    def read(conn, table):
        if table not in tables:
            raise KeyError(table)  # reporter_dqaudit is optional
        return tables[table].copy()

    monkeypatch.setattr(ss, "_read_table", read)
    return ss._prepare_for_mysql(ss._build_study_summary(object())).set_index("key")


@pytest.mark.parametrize("key", STUDIES)
def test_flag_follows_awards_list_membership(summary, key):
    assert summary.loc[key, "HEAL-Related"] == STUDIES[key][1]


def test_ctn_is_never_heal_related(summary):
    assert summary.loc["CTN-0001", "HEAL-Related"] == "N"
