# Purpose: Set Thrift endpoints, RPC timeouts, recovery windows, and source limits; validate hosts.
# Notes: Values come from .env and other settings sources. This configures connections and review
# limits, not the model runtime or GPUs.

"""Backend connection settings; no native model runtime configuration."""

import ipaddress
import re

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from app.model_config import ModelSettings


# Purpose: Recognize approved local hostnames, Kubernetes service names, and private addresses.
# References: app/inference/settings.py:InferenceSettings.local_thrift.
def local_host(host: str) -> bool:
    if host in {"localhost", "review-ollama", "host.docker.internal", "host.minikube.internal"}:
        return True
    label = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
    if re.fullmatch(rf"{label}\.{label}\.svc\.cluster\.local", host):
        return True
    try:
        address = ipaddress.ip_address(host)
        return address.is_loopback or any(
            address in ipaddress.ip_network(network)
            for network in ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16")
        )
    except ValueError:
        return False


class InferenceSettings(ModelSettings, BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore", hide_input_in_errors=True)

    thrift_host: str = "review-ollama.local-inference.svc.cluster.local"
    thrift_port: int = Field(default=9091, ge=1, le=65535)
    thrift_socket_timeout_seconds: float = Field(default=2, gt=0, le=10)
    thrift_recovery_seconds: float = Field(default=20, gt=0, le=60)
    source_max_chars: int = Field(default=12000, ge=1, le=32000)

    # Purpose: Reject a Thrift endpoint that does not identify a permitted local inference service.
    # References: Pydantic invokes this inherited after-validator during Settings construction in
    # app/main.py:create_app; app/worker/main.py:main; app/relay/main.py:main; app/recovery.py:main;
    # app/persistence/migrate.py:main; tests/functional/conftest.py:settings.
    # tests/core/test_config.py: test_release_sha_is_optional_but_must_be_a_git_style_hex_digest;
    # test_model_selection_and_sampling_are_configurable_from_environment.
    @model_validator(mode="after")
    def local_thrift(self):
        if not local_host(self.thrift_host):
            raise ValueError("THRIFT_HOST must identify a local inference service.")
        return self
