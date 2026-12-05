"""Checks for the Data Factory definitions and the deploy script. No Azure access needed."""

from __future__ import annotations

import datetime as dt
import json
import re
import sys
from pathlib import Path

import pytest

PIPELINES = Path(__file__).resolve().parents[1]
REPO = PIPELINES.parent
sys.path.insert(0, str(PIPELINES))
sys.path.insert(0, str(REPO / "ingestion"))

import deploy_adf  # noqa: E402
from deploy_adf import Arm, ArmError, load_definitions, main  # noqa: E402

ROOT = PIPELINES / "adf"
SUB, RG, FACTORY = "00000000-0000-0000-0000-000000000001", "rg-scip-dev", "adf-scip-test"


def definitions():
    return {(d.folder, d.name): d for d in load_definitions(ROOT, SUB, RG)}


def walk(node):
    """Yield every dict in a JSON tree."""
    if isinstance(node, dict):
        yield node
        for value in node.values():
            yield from walk(value)
    elif isinstance(node, list):
        for value in node:
            yield from walk(value)


# --------------------------------------------------------------------------- definitions


def test_names_order_and_placeholders():
    loaded = load_definitions(ROOT, SUB, RG)
    assert [d.folder for d in loaded] == ["linkedService"] * 2 + ["dataset"] * 3 + ["pipeline", "trigger"]
    scope = definitions()[("trigger", "tr_success_manifest")].properties["typeProperties"]["scope"]
    assert scope == f"/subscriptions/{SUB}/resourceGroups/{RG}/providers/Microsoft.Storage/storageAccounts/datalakesbjj"
    text = json.dumps([d.properties for d in loaded])
    assert "{subscriptionId}" not in text and "{resourceGroup}" not in text


def test_references_resolve():
    defs = definitions()
    names = {folder: {n for f, n in defs if f == folder} for folder in ("linkedService", "dataset", "pipeline")}
    for (folder, name), definition in defs.items():
        for node in walk(definition.properties):
            kind = node.get("type")
            if kind == "LinkedServiceReference":
                assert node["referenceName"] in names["linkedService"], (name, node)
            if kind == "DatasetReference":
                dataset = defs[("dataset", node["referenceName"])]
                assert set(node.get("parameters", {})) == set(dataset.properties["parameters"]), (name, node)
            if kind == "PipelineReference":
                assert node["referenceName"] in names["pipeline"], (name, node)


def test_expressions_only_use_declared_names():
    defs = definitions()
    pipeline = defs[("pipeline", "pl_load_bronze")].properties
    text = json.dumps(pipeline)
    activities = {node["name"] for node in walk(pipeline["activities"]) if "typeProperties" in node and "name" in node}
    assert set(re.findall(r"activity\('([^']+)'\)", text)) <= activities
    assert set(re.findall(r"pipeline\(\)\.parameters\.(\w+)", text)) <= set(pipeline["parameters"])
    for (folder, _), definition in defs.items():
        if folder == "dataset":
            used = set(re.findall(r"dataset\(\)\.(\w+)", json.dumps(definition.properties)))
            assert used <= set(definition.properties["parameters"])
    trigger = defs[("trigger", "tr_success_manifest")].properties
    assert set(trigger["pipelines"][0]["parameters"]) <= set(pipeline["parameters"])


# --------------------------------------------------------------------------- contract with the ingestion job


def _manifest():
    from ingest.config import TABLES
    from ingest.run import TableResult, build_manifest, manifest_path

    clock = dt.datetime(2016, 1, 8)
    spec = TABLES["sales.orders"]
    results = [
        TableResult(spec.name, spec.bronze_table, spec.watermark_column, dt.datetime(2016, 1, 1), clock,
                    "sales_orders/load_date=2016-01-08/run_id=r1", 412, ({"path": "p", "rows": 412, "bytes": 1},)),
        TableResult("Sales.Empty", "bronze.sales_empty", "LastEditedWhen", dt.datetime(2016, 1, 1), clock,
                    "sales_empty/load_date=2016-01-08/run_id=r1", 0, ()),
    ]
    manifest = build_manifest(run_id="r1", clock=clock, started_at=clock, completed_at=clock, image_tag="t", results=results)
    return json.loads(json.dumps(manifest)), manifest_path(clock, "r1")


def _split_args(inner: str) -> list[str]:
    args, depth, quoted, current = [], 0, False, ""
    i = 0
    while i < len(inner):
        ch = inner[i]
        if quoted:
            current += ch
            if ch == "'":
                if i + 1 < len(inner) and inner[i + 1] == "'":
                    current += "'"
                    i += 1
                else:
                    quoted = False
        elif ch == "'":
            quoted, current = True, current + ch
        elif ch in "(":
            depth, current = depth + 1, current + ch
        elif ch == ")":
            depth, current = depth - 1, current + ch
        elif ch == "," and depth == 0:
            args.append(current.strip())
            current = ""
        else:
            current += ch
        i += 1
    args.append(current.strip())
    return args


def evaluate_concat(expression: str, item: dict, manifest: dict) -> str:
    """Tiny evaluator for the @concat(...) expressions used in the pipeline."""
    assert expression.startswith("@concat(") and expression.endswith(")")
    out = []
    for arg in _split_args(expression[len("@concat("):-1]):
        if arg.startswith("'"):
            out.append(arg[1:-1].replace("''", "'"))
        elif arg.startswith("item()."):
            out.append(str(item[arg[len("item()."):]]))
        elif arg == "activity('ReadManifest').output.firstRow.run_id":
            out.append(manifest["run_id"])
        else:
            raise AssertionError(f"unsupported argument {arg}")
    return "".join(out)


def test_pipeline_reads_fields_the_ingestion_manifest_has():
    manifest, path = _manifest()
    text = json.dumps(definitions()[("pipeline", "pl_load_bronze")].properties)
    assert set(re.findall(r"firstRow\.(\w+)", text)) <= set(manifest)
    assert set(re.findall(r"item\(\)\.(\w+)", text)) <= set(manifest["tables"][0])
    # The trigger passes the folder path with the container in front of the manifest path.
    folder_path = "raw/" + path.rsplit("/", 1)[0]
    parts = folder_path.split("/")
    assert (parts[0], "/".join(parts[1:]), path.rsplit("/", 1)[1]) == (
        "raw", "_runs/load_date=2016-01-08/run_id=r1", "_SUCCESS.json")
    assert [t["table"] for t in manifest["tables"] if t["row_count"] > 0] == ["Sales.Orders"]


def test_pre_copy_script_deletes_only_this_run():
    manifest, _ = _manifest()
    pipeline = definitions()[("pipeline", "pl_load_bronze")].properties
    copy = next(n for n in walk(pipeline) if n.get("name") == "CopyToBronze")
    sql = evaluate_concat(copy["typeProperties"]["sink"]["preCopyScript"]["value"], manifest["tables"][0], manifest)
    assert sql == (
        "IF OBJECT_ID(N'bronze.sales_orders', N'U') IS NOT NULL "
        "DELETE FROM bronze.sales_orders WHERE _run_id = 'r1';"
    )
    schema, table = manifest["tables"][0]["bronze_table"].split(".")
    assert (schema, table) == ("bronze", "sales_orders")


# --------------------------------------------------------------------------- deploy script


class Response:
    def __init__(self, status: int, body=None):
        self.status_code = status
        self._body = body
        self.content = b"" if body is None else json.dumps(body).encode()
        self.text = self.content.decode()

    def json(self):
        if self._body is None:
            raise ValueError("no body")
        return self._body


class FakeArmSession:
    """Just enough of ARM for the deploy script, with a trigger state machine."""

    def __init__(self, trigger_state=None, subscription="Disabled", provider="Registered", factories=(FACTORY,)):
        self.calls = []
        self.trigger_state = trigger_state  # None = trigger does not exist yet
        self.subscription = subscription
        self.provider = provider
        self.factories = factories
        self.fail_put_of = None

    def request(self, method, url, json=None, headers=None, timeout=None):
        assert headers["Authorization"] == "Bearer tok"
        path = url.split("https://management.azure.com", 1)[1].split("?", 1)[0]
        self.calls.append((method, path, json))
        if path == "/subscriptions":
            return Response(200, {"value": [{"subscriptionId": SUB, "displayName": "Azure subscription 1", "state": "Enabled"}]})
        if path.endswith("/providers/Microsoft.EventGrid"):
            return Response(200, {"registrationState": self.provider})
        if path.endswith("/providers/Microsoft.EventGrid/register"):
            self.provider = "Registered"
            return Response(200, {})
        if path.endswith("/providers/Microsoft.DataFactory/factories"):
            return Response(200, {"value": [{"name": f} for f in self.factories]})
        if "/triggers/" in path:
            return self._trigger(method, path, json)
        if method == "PUT":
            if self.fail_put_of and path.endswith(self.fail_put_of):
                return Response(400, {"error": {"code": "BadRequest", "message": "Invalid template"}})
            return Response(200, {"name": path.rsplit("/", 1)[1], **json})
        raise AssertionError(f"unexpected call {method} {path}")

    def _trigger(self, method, path, body):
        action = path.rsplit("/", 1)[1]
        if method == "GET":
            if self.trigger_state is None:
                return Response(404, {"error": {"code": "NotFound", "message": "no trigger"}})
            return Response(200, {"properties": {"runtimeState": self.trigger_state}})
        if method == "PUT":
            assert self.trigger_state in (None, "Stopped"), "a started trigger cannot be updated"
            self.trigger_state = "Stopped"
            return Response(200, {})
        if action == "stop":
            self.trigger_state = "Stopped"
            return Response(202)
        if action == "getEventSubscriptionStatus":
            return Response(200, {"status": self.subscription})
        if action == "subscribeToEvents":
            self.subscription = "Enabled"
            return Response(202)
        if action == "start":
            assert self.subscription == "Enabled", "event trigger started before its subscription was enabled"
            self.trigger_state = "Started"
            return Response(202)
        raise AssertionError(f"unexpected trigger call {method} {path}")


def run_main(session, *argv):
    arm = Arm(lambda: "tok", session=session, sleep=lambda s: None)
    return main(list(argv), arm=arm)


def actions(session):
    return [(m, p.rsplit("/", 2)[-2] + "/" + p.rsplit("/", 1)[-1]) for m, p, _ in session.calls]


def test_first_deploy(capsys):
    session = FakeArmSession()
    assert run_main(session) == 0

    puts = [p.split("/factories/")[1] for m, p, _ in session.calls if m == "PUT"]
    assert puts == [
        f"{FACTORY}/linkedservices/ls_adls_datalake",
        f"{FACTORY}/linkedservices/ls_sql_wwi_dw",
        f"{FACTORY}/datasets/ds_adls_manifest_json",
        f"{FACTORY}/datasets/ds_adls_parquet",
        f"{FACTORY}/datasets/ds_sql_wwi_dw_table",
        f"{FACTORY}/pipelines/pl_load_bronze",
        f"{FACTORY}/triggers/tr_success_manifest",
    ]
    trigger_calls = [(m, p.rsplit("/", 1)[1]) for m, p, _ in session.calls if "/triggers/" in p]
    assert trigger_calls == [
        ("GET", "tr_success_manifest"),
        ("PUT", "tr_success_manifest"),
        ("POST", "subscribeToEvents"),
        ("POST", "getEventSubscriptionStatus"),
        ("POST", "start"),
        ("GET", "tr_success_manifest"),
    ]
    body = next(b for m, p, b in session.calls if m == "PUT" and p.endswith("/triggers/tr_success_manifest"))
    assert set(body) == {"properties"} and SUB in body["properties"]["typeProperties"]["scope"]
    assert "started trigger tr_success_manifest" in capsys.readouterr().out


def test_redeploy_stops_a_started_trigger_and_resubscribes():
    session = FakeArmSession(trigger_state="Started", subscription="Enabled")
    assert run_main(session) == 0
    trigger_calls = [(m, p.rsplit("/", 1)[1]) for m, p, _ in session.calls if "/triggers/" in p]
    assert trigger_calls == [
        ("GET", "tr_success_manifest"),
        ("POST", "stop"),
        ("GET", "tr_success_manifest"),
        ("PUT", "tr_success_manifest"),
        ("POST", "subscribeToEvents"),
        ("POST", "getEventSubscriptionStatus"),
        ("POST", "start"),
        ("GET", "tr_success_manifest"),
    ]
    assert session.trigger_state == "Started"


def test_no_start_leaves_the_trigger_stopped():
    session = FakeArmSession()
    assert run_main(session, "--no-start") == 0
    assert session.trigger_state == "Stopped"
    assert not any(p.endswith(("/start", "/subscribeToEvents")) for _, p, _ in session.calls)


def test_registers_event_grid_when_needed():
    session = FakeArmSession(provider="NotRegistered")
    assert run_main(session) == 0
    assert any(p.endswith("/providers/Microsoft.EventGrid/register") for _, p, _ in session.calls)


def test_arm_error_is_reported_and_stops_the_deploy(capsys):
    session = FakeArmSession()
    session.fail_put_of = "/pipelines/pl_load_bronze"
    assert run_main(session) == 1
    assert "BadRequest: Invalid template" in capsys.readouterr().err
    assert not any("/triggers/" in p for _, p, _ in session.calls)


def test_several_factories_need_an_explicit_name(capsys):
    session = FakeArmSession(factories=("adf-a", "adf-b"))
    assert run_main(session) == 1
    assert "Pass --factory" in capsys.readouterr().err
    assert run_main(FakeArmSession(factories=("adf-a", "adf-b")), "--factory", "adf-b") == 0


def test_wait_for_times_out():
    arm = Arm(lambda: "tok", session=FakeArmSession(), sleep=lambda s: None)
    with pytest.raises(ArmError, match="Timed out"):
        arm.wait_for(lambda: False, "something", timeout=30, interval=10)


def test_token_is_cached():
    class Credential:
        calls = 0

        def get_token(self, scope):
            Credential.calls += 1
            return type("T", (), {"token": "tok", "expires_on": 10**12})()

    get = deploy_adf.token_provider(Credential())
    assert (get(), get()) == ("tok", "tok") and Credential.calls == 1


def test_pipeline_starts_the_dbt_job_after_the_copies():
    pipeline = definitions()[("pipeline", "pl_load_bronze")].properties
    start = next(a for a in pipeline["activities"] if a["name"] == "StartDbtJob")
    assert start["dependsOn"] == [{"activity": "ForEachTable", "dependencyConditions": ["Succeeded"]}]
    props = start["typeProperties"]
    assert props["method"] == "POST" and props["turnOffAsync"] is True
    assert props["authentication"] == {"type": "MSI", "resource": "https://management.azure.com/"}
    assert props["url"] == (
        f"https://management.azure.com/subscriptions/{SUB}/resourceGroups/{RG}"
        "/providers/Microsoft.App/jobs/job-dbt/start?api-version=2024-03-01"
    )
