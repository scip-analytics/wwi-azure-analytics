"""Deploy the Data Factory definitions in pipelines/adf through Azure Resource Manager.

Run from the repository root with the ingestion virtual environment active and
`az login` done (any account with Owner or Contributor on rg-scip-dev):

    python pipelines/deploy_adf.py                  # deploy everything, start the trigger
    python pipelines/deploy_adf.py --no-start       # deploy, leave the trigger stopped
    python pipelines/deploy_adf.py --factory NAME   # when the resource group has several factories

Definitions are deployed in dependency order: linked services, datasets,
pipelines, triggers. A started trigger is stopped before it is updated, and a
storage event trigger is subscribed to Event Grid before it is started.
The JSON files use the layout of Data Factory's Git integration, so the folder can
later be connected to the factory directly.
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

ARM = "https://management.azure.com"
ADF_API = "2018-06-01"
PROVIDERS_API = "2021-04-01"
SUBSCRIPTIONS_API = "2022-12-01"
DEFAULT_ROOT = Path(__file__).resolve().parent / "adf"

# (folder in pipelines/adf, ARM collection), in deployment order.
ORDER = (
    ("linkedService", "linkedservices"),
    ("dataset", "datasets"),
    ("pipeline", "pipelines"),
    ("trigger", "triggers"),
)


class ArmError(RuntimeError):
    """An Azure Resource Manager call failed or a wait timed out."""


@dataclass(frozen=True)
class Definition:
    folder: str
    collection: str
    name: str
    properties: dict[str, Any]


def load_definitions(root: Path, subscription_id: str, resource_group: str) -> list[Definition]:
    definitions: list[Definition] = []
    for folder, collection in ORDER:
        for path in sorted((root / folder).glob("*.json")):
            text = path.read_text(encoding="utf-8")
            text = text.replace("{subscriptionId}", subscription_id).replace("{resourceGroup}", resource_group)
            document = json.loads(text)
            if document.get("name") != path.stem:
                raise ValueError(f"{path}: 'name' must equal the file name ({path.stem}).")
            definitions.append(Definition(folder, collection, document["name"], document["properties"]))
    if not definitions:
        raise ValueError(f"No definitions found under {root}.")
    return definitions


def token_provider(credential: Any, scope: str = ARM + "/.default") -> Callable[[], str]:
    """Return a function that hands out a cached ARM token, refreshed shortly before expiry."""
    cache: dict[str, Any] = {}

    def get() -> str:
        token = cache.get("token")
        if token is None or token.expires_on - time.time() < 300:
            token = credential.get_token(scope)
            cache["token"] = token
        return token.token

    return get


class Arm:
    def __init__(
        self,
        get_token: Callable[[], str],
        session: Any = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if session is None:
            import requests  # installed with azure-core

            session = requests.Session()
        self._session = session
        self._get_token = get_token
        self._sleep = sleep

    def call(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        *,
        api_version: str = ADF_API,
        allow_404: bool = False,
    ) -> dict[str, Any] | None:
        response = self._session.request(
            method,
            f"{ARM}{path}?api-version={api_version}",
            json=body,
            headers={"Authorization": f"Bearer {self._get_token()}"},
            timeout=60,
        )
        if allow_404 and response.status_code == 404:
            return None
        if response.status_code >= 400:
            try:
                error = response.json().get("error", {})
                detail = f"{error.get('code')}: {error.get('message')}"
            except ValueError:
                detail = response.text[:500]
            raise ArmError(f"{method} {path} failed with HTTP {response.status_code}. {detail}")
        if not response.content:
            return {}
        try:
            return response.json()
        except ValueError:
            return {}

    def wait_for(self, check: Callable[[], bool], what: str, timeout: int = 300, interval: int = 10) -> None:
        for _ in range(max(1, timeout // interval)):
            if check():
                return
            self._sleep(interval)
        if not check():
            raise ArmError(f"Timed out after {timeout} s waiting for {what}.")


def detect_subscription(arm: Arm) -> str:
    subscriptions = arm.call("GET", "/subscriptions", api_version=SUBSCRIPTIONS_API)["value"]
    enabled = [s for s in subscriptions if s.get("state") == "Enabled"]
    if len(enabled) != 1:
        names = ", ".join(s.get("displayName", s["subscriptionId"]) for s in enabled) or "none"
        raise ArmError(f"Expected exactly one enabled subscription, found: {names}. Pass --subscription-id.")
    return enabled[0]["subscriptionId"]


def detect_factory(arm: Arm, subscription_id: str, resource_group: str) -> str:
    path = f"/subscriptions/{subscription_id}/resourceGroups/{resource_group}/providers/Microsoft.DataFactory/factories"
    factories = arm.call("GET", path)["value"]
    if len(factories) != 1:
        names = ", ".join(f["name"] for f in factories) or "none"
        raise ArmError(f"Expected exactly one data factory in {resource_group}, found: {names}. Pass --factory.")
    return factories[0]["name"]


def ensure_provider(arm: Arm, subscription_id: str, namespace: str, log: Callable[[str], None]) -> None:
    path = f"/subscriptions/{subscription_id}/providers/{namespace}"

    def registered() -> bool:
        return arm.call("GET", path, api_version=PROVIDERS_API).get("registrationState") == "Registered"

    if registered():
        return
    log(f"registering resource provider {namespace} (can take a few minutes)")
    arm.call("POST", path + "/register", api_version=PROVIDERS_API)
    arm.wait_for(registered, f"{namespace} to register", timeout=600)


def _runtime_state(arm: Arm, path: str) -> str | None:
    return (arm.call("GET", path) or {}).get("properties", {}).get("runtimeState")


def deploy_trigger(arm: Arm, path: str, definition: Definition, start: bool, log: Callable[[str], None]) -> None:
    existing = arm.call("GET", path, allow_404=True)
    if existing and existing.get("properties", {}).get("runtimeState") == "Started":
        log(f"stopping trigger {definition.name} to update it")
        arm.call("POST", path + "/stop")
        arm.wait_for(lambda: _runtime_state(arm, path) == "Stopped", f"trigger {definition.name} to stop")
    arm.call("PUT", path, {"properties": definition.properties})
    log(f"deployed trigger {definition.name}")
    if not start:
        log(f"trigger {definition.name} left stopped (--no-start)")
        return

    if definition.properties.get("type") == "BlobEventsTrigger":
        # Subscribe on every deploy, not only the first: the Event Grid subscription
        # carries the trigger's path filters, so a changed filter must be pushed again.

        def subscribed() -> bool:
            return arm.call("POST", path + "/getEventSubscriptionStatus").get("status") == "Enabled"

        log(f"subscribing trigger {definition.name} to storage events (can take a few minutes)")
        arm.call("POST", path + "/subscribeToEvents")
        arm.wait_for(subscribed, f"the event subscription of {definition.name}", timeout=600)

    arm.call("POST", path + "/start")
    arm.wait_for(lambda: _runtime_state(arm, path) == "Started", f"trigger {definition.name} to start")
    log(f"started trigger {definition.name}")


def deploy(
    arm: Arm,
    factory_path: str,
    definitions: list[Definition],
    *,
    start_triggers: bool,
    log: Callable[[str], None],
) -> None:
    for definition in definitions:
        path = f"{factory_path}/{definition.collection}/{definition.name}"
        if definition.collection == "triggers":
            deploy_trigger(arm, path, definition, start_triggers, log)
        else:
            arm.call("PUT", path, {"properties": definition.properties})
            log(f"deployed {definition.folder} {definition.name}")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Deploy the Data Factory definitions in pipelines/adf.")
    parser.add_argument("--subscription-id", help="Default: the only enabled subscription you can see.")
    parser.add_argument("--resource-group", default="rg-scip-dev")
    parser.add_argument("--factory", help="Default: the only data factory in the resource group.")
    parser.add_argument("--no-start", action="store_true", help="Deploy the trigger but leave it stopped.")
    parser.add_argument("--root", type=Path, default=DEFAULT_ROOT, help=argparse.SUPPRESS)
    return parser


def main(argv: list[str] | None = None, arm: Arm | None = None) -> int:
    args = build_parser().parse_args(argv)

    def log(message: str) -> None:
        print(message, flush=True)

    if arm is None:
        from azure.identity import DefaultAzureCredential

        arm = Arm(token_provider(DefaultAzureCredential(process_timeout=60)))
    try:
        subscription_id = args.subscription_id or detect_subscription(arm)
        factory = args.factory or detect_factory(arm, subscription_id, args.resource_group)
        definitions = load_definitions(args.root, subscription_id, args.resource_group)
        if any(d.properties.get("type") == "BlobEventsTrigger" for d in definitions):
            ensure_provider(arm, subscription_id, "Microsoft.EventGrid", log)
        factory_path = (
            f"/subscriptions/{subscription_id}/resourceGroups/{args.resource_group}"
            f"/providers/Microsoft.DataFactory/factories/{factory}"
        )
        log(f"deploying {len(definitions)} definitions to data factory {factory}")
        deploy(arm, factory_path, definitions, start_triggers=not args.no_start, log=log)
    except (ArmError, ValueError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    log("done")
    return 0


if __name__ == "__main__":
    sys.exit(main())
