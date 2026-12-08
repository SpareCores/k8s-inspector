"""Shared fixtures. Tests never touch a cluster or a cloud: pass fakes into `Kube`/`Storage` consumers."""

import pytest

from k8s_inspector.model import Config, EnvConfig, Settings


@pytest.fixture
def config() -> Config:
    return Config(env=EnvConfig(bucket="test-bucket", bucket_region="eu-test-1"), settings=Settings())


@pytest.fixture(autouse=True)
def no_keeper_cost_data(monkeypatch):
    """The cost data in `run.json` comes from Keeper: tests never ask it (override to give an answer)."""
    from k8s_inspector import keeper

    monkeypatch.setattr(keeper, "ondemand_prices", lambda env, vendor, sku: {})
    monkeypatch.setattr(keeper, "server_facts", lambda env, vendor, sku: {"hypervisor": "KVM"})


@pytest.fixture(autouse=True)
def fetcher_digest(monkeypatch):
    """The catalogue has no digest for the fetcher image until the image exists (DEV-1269)."""
    from dataclasses import replace

    from k8s_inspector import tasks

    service = replace(tasks._loaded()[1]["fetcher"], digest="sha256:f")
    monkeypatch.setattr(tasks, "get_service", lambda name: service)
