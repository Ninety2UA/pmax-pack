"""Dataset access-entry grants: idempotent, role-mapped, member-typed."""
from __future__ import annotations

import importlib.util
from pathlib import Path
from types import SimpleNamespace

PRODUCT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "grant_dataset_access", PRODUCT / "deploy" / "lib" / "grant_dataset_access.py"
)
mod = importlib.util.module_from_spec(SPEC)
assert SPEC.loader is not None
SPEC.loader.exec_module(mod)


class FakeDataset:
    def __init__(self, entries):
        self.access_entries = entries


class FakeClient:
    def __init__(self, entries):
        self.dataset = FakeDataset(entries)
        self.updates = []

    def get_dataset(self, ref):
        return self.dataset

    def update_dataset(self, ds, fields):
        self.updates.append((list(ds.access_entries), fields))


def test_service_account_grant_is_writer_by_email_and_idempotent():
    client = FakeClient([])
    sa = "serviceAccount:pmax-runtime@p.iam.gserviceaccount.com"
    assert mod.grant(client, "p", "pmax_raw", sa, "roles/bigquery.dataEditor") == "granted"
    (entries, fields), = client.updates
    entry = entries[-1]
    assert (entry.role, entry.entity_type, entry.entity_id) == (
        "WRITER", "userByEmail", "pmax-runtime@p.iam.gserviceaccount.com")
    assert fields == ["access_entries"]
    client.dataset.access_entries = entries
    assert mod.grant(client, "p", "pmax_raw", sa, "roles/bigquery.dataEditor") == "exists"
    assert len(client.updates) == 1


def test_principal_set_binds_as_iam_member_reader():
    client = FakeClient([])
    member = "principalSet://iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/attribute.repository_id/2"
    assert mod.grant(client, "p", "pmax_ci_scratch", member, "roles/bigquery.dataViewer") == "granted"
    entry = client.updates[0][0][-1]
    assert (entry.role, entry.entity_type, entry.entity_id) == ("READER", "iamMember", member)


class ProjectClient:
    """Datasets by name; each read returns a fresh copy, each update stores it."""

    instances: list["ProjectClient"] = []
    fail_at_update: int | None = None

    def __init__(self, project=None):
        self.entries: dict[str, list] = {}
        self.calls: list[tuple[str, str]] = []
        ProjectClient.instances.append(self)

    def get_dataset(self, ref):
        name = ref.split(".", 1)[1]
        self.calls.append(("get", name))
        return SimpleNamespace(name=name, access_entries=list(self.entries.get(name, [])))

    def update_dataset(self, ds, fields):
        self.calls.append(("update", ds.name))
        if self.fail_at_update == sum(call[0] == "update" for call in self.calls):
            raise RuntimeError("injected update failure")
        self.entries[ds.name] = list(ds.access_entries)


def _main(monkeypatch, argv, fail_at_update=None):
    from google.cloud import bigquery

    ProjectClient.instances = []
    ProjectClient.fail_at_update = fail_at_update
    monkeypatch.setattr(bigquery, "Client", ProjectClient)
    return mod.main(["--project=p", *argv])


def _triple(dataset, member, role="roles/bigquery.dataEditor"):
    return [f"--dataset={dataset}", f"--member={member}", f"--role={role}"]


RUNTIME = "serviceAccount:pmax-runtime@p.iam.gserviceaccount.com"
LOOKER = "serviceAccount:pmax-looker@p.iam.gserviceaccount.com"


def test_several_grants_in_one_call_run_in_the_order_given(monkeypatch, capsys):
    argv = _triple("pmax_raw", RUNTIME) + _triple("pmax_marts", RUNTIME) + _triple("pmax_ops", RUNTIME)
    assert _main(monkeypatch, argv) == 0
    (client,) = ProjectClient.instances
    assert client.calls == [("get", "pmax_raw"), ("update", "pmax_raw"), ("get", "pmax_marts"),
                            ("update", "pmax_marts"), ("get", "pmax_ops"), ("update", "pmax_ops")]
    assert capsys.readouterr().out.splitlines() == [
        f"dataset access granted: roles/bigquery.dataEditor on p:{name}" for name in ("pmax_raw", "pmax_marts", "pmax_ops")]


def test_two_grants_on_one_dataset_both_end_in_its_entries(monkeypatch):
    argv = _triple("pmax_reporting", RUNTIME) + _triple("pmax_reporting", LOOKER, "roles/bigquery.dataViewer")
    assert _main(monkeypatch, argv) == 0
    (client,) = ProjectClient.instances
    entries = {(e.role, e.entity_id) for e in client.entries["pmax_reporting"]}
    assert entries == {("WRITER", RUNTIME.split(":", 1)[1]), ("READER", LOOKER.split(":", 1)[1])}


def test_a_failure_at_the_third_grant_keeps_the_first_two_and_tries_no_later(monkeypatch):
    argv = [arg for name in ("a", "b", "c", "d") for arg in _triple(name, RUNTIME)]
    try:
        _main(monkeypatch, argv, fail_at_update=3)
    except RuntimeError:
        pass
    else:
        raise AssertionError("the third grant's failure did not stop the call")
    (client,) = ProjectClient.instances
    assert sorted(client.entries) == ["a", "b"]
    assert ("get", "d") not in client.calls


def test_unequal_flag_counts_are_refused_before_any_read(monkeypatch, capsys):
    import pytest

    argv = _triple("a", RUNTIME) + ["--dataset=b", f"--member={RUNTIME}"]
    with pytest.raises(SystemExit) as exit_info:
        _main(monkeypatch, argv)
    assert exit_info.value.code == 2
    assert ProjectClient.instances == []
    assert "must occur equally often" in capsys.readouterr().err


def test_one_triple_behaves_as_a_single_grant(monkeypatch, capsys):
    assert _main(monkeypatch, _triple("pmax_raw", RUNTIME)) == 0
    (client,) = ProjectClient.instances
    assert client.calls == [("get", "pmax_raw"), ("update", "pmax_raw")]
    assert capsys.readouterr().out == "dataset access granted: roles/bigquery.dataEditor on p:pmax_raw\n"
