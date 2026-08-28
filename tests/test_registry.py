import textwrap
import pytest

from ingest.registry import RegistryError, load_registry

BASE = """
defaults:
  url_template: "https://x/public?/tableview/{table}"
  params: {rs:Format: CSV, Top100: "false"}
  cadence: daily
  timeout_s: 60
  connect_timeout_s: 10
  max_retries: 5
  backoff_base_s: 2
  min_interval_s: 2
  user_agent: "test/0.1 (+me@real.org)"
  volatile_columns: [datesyncNPD]
tables:
%s
"""


def write(tmp_path, tables_yaml):
    p = tmp_path / "sources.yml"
    p.write_text(BASE % textwrap.indent(textwrap.dedent(tables_yaml), "  "))
    return p


def test_loads_and_builds_url(tmp_path):
    p = write(tmp_path, "- name: field_production_monthly\n")
    defaults, specs = load_registry(p)
    assert defaults.max_retries == 5
    assert specs[0].url.startswith("https://x/public?/tableview/field_production_monthly&")
    assert "Top100=false" in specs[0].url
    assert specs[0].expected_columns is None      # unpinned falls back to prev-fetch drift


def test_rejects_yaml_ellipsis_placeholder(tmp_path):
    # `expected_columns: [...]` is valid YAML and parses to the list ['...'],
    # which would make every fetch fail drift against a column named '...'.
    p = write(tmp_path, "- name: wellbore_development_all\n  expected_columns: [...]\n")
    with pytest.raises(RegistryError, match=r"literal '\.\.\.'"):
        load_registry(p)


def test_rejects_duplicate_table_names(tmp_path):
    p = write(tmp_path, "- name: field_description\n- name: field_description\n")
    with pytest.raises(RegistryError, match="duplicate table name"):
        load_registry(p)


def test_rejects_missing_top100(tmp_path):
    # Verified against the live endpoint: without Top100=false the server returns
    # 301 rows instead of 28,349. Losing it silently would be catastrophic.
    p = tmp_path / "s.yml"
    p.write_text(BASE.replace(', Top100: "false"', "") % "  - name: a\n")
    with pytest.raises(RegistryError, match="Top100"):
        load_registry(p)


def test_rejects_unknown_default_key(tmp_path):
    p = tmp_path / "s.yml"
    p.write_text(BASE.replace("  cadence: daily", "  cadence: daily\n  typo_key: 1") % "  - name: a\n")
    with pytest.raises(RegistryError, match="unknown keys"):
        load_registry(p)


def test_rejects_missing_file(tmp_path):
    with pytest.raises(RegistryError, match="registry not found"):
        load_registry(tmp_path / "nope.yml")
