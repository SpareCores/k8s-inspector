"""Keeper API client: the ACTIVE servers and task eligibility (autoPlan; forced runs skip it).

Implements decision K25: keep the HTTP call, fail closed (any error means "blocked"). Port of sc-inspector
`keeper_client.py` (`/inspector/server/<vendor>/<sku>/task_block_reason_codes`), with `urllib.request`.
"""

import json
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Sequence

from k8s_inspector.model import EnvConfig

DEFAULT_API_BASE = "https://keeper.sparecores.net"  # the legacy default
TIMEOUT_SECONDS = 60
UNKNOWN_SKU = "KEEPER_UNKNOWN_SKU"  # reason recorded for every task of a SKU Keeper answers 404 for


def _read_key(env: EnvConfig) -> str | None:
    """The API key, or None when no key file is configured or the (optional) Secret mount is absent."""
    if not env.keeper_api_key_file:
        return None
    try:
        with open(env.keeper_api_key_file) as f:
            return f.read().strip()
    except FileNotFoundError:
        return None


def _fetch(url: str, key: str | None) -> object | None:
    """Parsed JSON of a GET, None on 404; `RuntimeError` for everything else."""
    request = urllib.request.Request(url, headers={"Authorization": f"Bearer {key}"} if key else {})
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT_SECONDS) as response:  # noqa: S310 (configured base URL)
            return json.loads(response.read())
    except urllib.error.HTTPError as e:
        if e.code == 404:
            return None
        raise RuntimeError(f"keeper HTTP {e.code} for {url}") from e
    except (OSError, ValueError) as e:  # URLError, timeouts, bad JSON
        raise RuntimeError(f"keeper request failed: {url}: {e}") from e


def _get(url: str, key: str | None) -> dict | None:
    """Parsed JSON object of a GET, None on 404; `RuntimeError` for everything else."""
    data = _fetch(url, key)
    if data is not None and not isinstance(data, dict):
        raise RuntimeError(f"keeper returned unexpected JSON type for {url}")
    return data


def block_reasons(
    env: EnvConfig, vendor: str, skus: list[str], task_names: Sequence[str] | None = None
) -> dict[str, dict[str, list[str]]]:
    """`{sku: {task_name: [reason codes]}}`; a task absent from a SKU's dict is eligible. Raises
    `RuntimeError` when Keeper cannot be reached or answers unexpectedly (the planner then plans nothing for
    that cycle). A SKU unknown to Keeper (404) has every task blocked with `UNKNOWN_SKU`. `task_names` defaults
    to the catalogue (`tasks.all_tasks()`)."""
    if task_names is None:
        from k8s_inspector import tasks

        task_names = [t.name for t in tasks.all_tasks()]
    base = (env.keeper_api_base or DEFAULT_API_BASE).rstrip("/")
    key = _read_key(env)
    query = urllib.parse.urlencode([("tasks", name) for name in task_names])
    result: dict[str, dict[str, list[str]]] = {}
    for sku in skus:
        path = f"/inspector/server/{urllib.parse.quote(vendor, safe='')}/{urllib.parse.quote(sku, safe='')}"
        data = _get(f"{base}{path}/task_block_reason_codes?{query}", key)
        if data is None:
            result[sku] = {name: [UNKNOWN_SKU] for name in task_names}
        else:
            result[sku] = {name: list(reasons) for name, reasons in data.items() if reasons}
    return result


def active_servers_block_reasons(
    env: EnvConfig, task_names: Sequence[str]
) -> dict[str, dict[str, dict[str, list[str]]]]:
    """`{vendor: {sku: {task_name: [reason codes]}}}` of every ACTIVE server in one call (legacy
    `servers_task_block_reasons`); a task absent from a SKU's dict is eligible. The SKU list is the planner's list
    of candidates. Raises `RuntimeError` when Keeper cannot be reached or answers unexpectedly."""
    base = (env.keeper_api_base or DEFAULT_API_BASE).rstrip("/")
    query = urllib.parse.urlencode([("tasks", name) for name in task_names])
    url = f"{base}/inspector/servers/task_block_reason_codes?{query}"
    data = _get(url, _read_key(env))
    if data is None:
        raise RuntimeError(f"keeper HTTP 404 for {url}")
    try:
        return {
            vendor: {
                sku: {task: list(reasons) for task, reasons in found.items() if reasons} for sku, found in skus.items()
            }
            for vendor, skus in data.items()
        }
    except (AttributeError, TypeError) as e:
        raise RuntimeError(f"keeper returned unexpected JSON for {url}") from e


def _base(env: EnvConfig) -> str:
    return (env.keeper_api_base or DEFAULT_API_BASE).rstrip("/")


def list_rows(env: EnvConfig, path: str, params: Sequence[tuple[str, str]] = ()) -> list[dict]:
    """The JSON list a GET returns (empty on 404); `RuntimeError` for everything else."""
    url = f"{_base(env)}{path}" + (f"?{urllib.parse.urlencode(params)}" if params else "")
    data = _fetch(url, _read_key(env))
    if data is None:
        return []
    if not isinstance(data, list):
        raise RuntimeError(f"keeper returned unexpected JSON type for {url}")
    return data


def region_ids(env: EnvConfig, vendor: str) -> dict[str, str]:
    """`{region api_reference: Keeper region_id}` of the vendor (price rows and server filters use the id)."""
    rows = list_rows(env, "/regions", [("vendor", vendor)])
    return {row["api_reference"]: str(row["region_id"]) for row in rows if row.get("vendor_id", vendor) == vendor}


def server_facts(env: EnvConfig, vendor: str, sku: str) -> dict | None:
    """`family`, `series`, `cpu_arch`, `gpu_count`, `vcpus`, `memory_gib` and `hypervisor` of a server, from
    Keeper's `/v2/server/<vendor>/<sku>` fields `family`, `series`, `cpu_architecture`, `accelerator_count`, `vcpus`,
    `memory_amount` (MiB, converted to GiB) and `hypervisor` ("Bare metal", "KVM", ...; empty is None). A field
    Keeper lacks is None. None when Keeper does not know the SKU; `RuntimeError` when it cannot be reached."""
    data = _get(
        f"{_base(env)}/v2/server/{urllib.parse.quote(vendor, safe='')}/{urllib.parse.quote(sku, safe='')}",
        _read_key(env),
    )
    return _facts(data) if data is not None else None


def _facts(data: dict) -> dict:
    """`server_facts` of a `/v2/server` record."""
    count = data.get("accelerator_count")
    memory_mib = data.get("memory_amount")
    return {
        "family": data.get("family"),
        "series": data.get("series"),
        "cpu_arch": data.get("cpu_architecture"),
        "gpu_count": int(count) if count is not None else None,
        "vcpus": data.get("vcpus"),
        "memory_gib": memory_mib / 1024 if memory_mib is not None else None,
        "hypervisor": data.get("hypervisor") or None,
    }


def ondemand_prices(env: EnvConfig, vendor: str, sku: str) -> dict[str, float | None] | None:
    """`{region api_reference: USD per hour}` of the on-demand price of a server in every region Keeper lists for
    the vendor, from the ACTIVE price rows of `/server/<vendor>/<sku>/prices` (the cheapest zone); None for a
    region without an on-demand offer. None when Keeper does not know the SKU; `RuntimeError` when it cannot be
    reached."""
    path = f"/server/{urllib.parse.quote(vendor, safe='')}/{urllib.parse.quote(sku, safe='')}/prices"
    data = _fetch(f"{_base(env)}{path}", _read_key(env))
    if data is None:
        return None
    if not isinstance(data, list):
        raise RuntimeError(f"keeper returned unexpected JSON type for {path}")
    by_id: dict[str, float] = {}
    for row in data:
        if row.get("status") == "active" and row.get("allocation") == "ondemand" and row.get("price") is not None:
            region = str(row["region_id"])
            by_id[region] = min(float(row["price"]), by_id.get(region, float("inf")))
    return {name: by_id.get(region_id) for name, region_id in region_ids(env, vendor).items()}


def ondemand_price_fields(prices: dict[str, float | None] | None, region: str | None) -> dict:
    """The `ondemand_price` and `ondemand_price_reason` attempt fields for `region`, from `ondemand_prices`."""
    if prices is None:
        return {"ondemand_price": None, "ondemand_price_reason": "keeper_unknown_sku"}
    if region not in prices:
        return {"ondemand_price": None, "ondemand_price_reason": "region_not_in_keeper"}
    if prices[region] is None:
        return {"ondemand_price": None, "ondemand_price_reason": "no_ondemand_offer"}
    return {"ondemand_price": prices[region]}


def sku_market(env: EnvConfig, vendor: str, sku: str, ids: dict[str, str]) -> dict | None:
    """What the planner ranks and places a SKU by: `series`, `accelerators` (`accelerator_count`),
    `memory_generation` (a string like "DDR5", None when Keeper has none), `vcpus`, `memory_gib` and the cheapest
    ACTIVE price per region, `ondemand` and `spot` (`{region api_reference: USD per hour}`, only regions with an
    offer). `ids` is `region_ids(env, vendor)`, which the caller keeps. Two calls: `/v2/server/<vendor>/<sku>` and
    `/server/<vendor>/<sku>/prices`. None when Keeper does not know the SKU; `RuntimeError` when it cannot be
    reached."""
    quoted = f"{urllib.parse.quote(vendor, safe='')}/{urllib.parse.quote(sku, safe='')}"
    server = _get(f"{_base(env)}/v2/server/{quoted}", _read_key(env))
    rows = _fetch(f"{_base(env)}/server/{quoted}/prices", _read_key(env))
    if server is None or rows is None:
        return None
    if not isinstance(rows, list):
        raise RuntimeError(f"keeper returned unexpected JSON type for /server/{quoted}/prices")
    names = {region_id: name for name, region_id in ids.items()}
    prices: dict[str, dict[str, float]] = {"ondemand": {}, "spot": {}}
    for row in rows:
        by_region = prices.get(row.get("allocation"))
        region = names.get(str(row.get("region_id")))
        if row.get("status") == "active" and by_region is not None and region and row.get("price") is not None:
            by_region[region] = min(float(row["price"]), by_region.get(region, float("inf")))
    facts = _facts(server)
    return {
        "series": facts["series"],
        "accelerators": facts["gpu_count"] or 0,
        "memory_generation": server.get("memory_generation"),
        "vcpus": facts["vcpus"],
        "memory_gib": facts["memory_gib"],
        **prices,
    }
