"""Rendering the platform deployment: names, Secrets, Pod Security and network wiring."""

import json
from pathlib import Path

import pytest
import yaml

from scripts.render_deploy import render

pytestmark = pytest.mark.unit

ROOT = Path(__file__).resolve().parents[2]
EXAMPLE = json.loads((ROOT / "deploy" / "platform-environment.example.json").read_text())
DIGEST = "ghcr.io/godfreylyu/review-backend@sha256:" + "a" * 64


def documents(raw=EXAMPLE, image=DIGEST, **overrides):
    options = {
        "image": image,
        "allowed_origin": "http://localhost:8080",
        "release_sha": "abc1234",
        "inference_namespace": None,
        "inference_port": 9091,
    } | overrides
    text = render(raw, **options)
    assert "${" not in text
    return {(doc["kind"], doc["metadata"]["name"]): doc for doc in yaml.safe_load_all(text)}


def pod(doc):
    return doc["spec"]["template"]["spec"]


def test_every_object_lands_in_the_platform_application_namespace():
    docs = documents()
    assert {doc["metadata"]["namespace"] for doc in docs.values()} == {"review-dev-app"}
    config = docs["ConfigMap", "review-backend"]["data"]
    assert config["KAFKA_BOOTSTRAP_SERVERS"] == (
        "review-dev-kafka-kafka-bootstrap.kafka.svc.cluster.local:9093"
    )
    assert (config["KAFKA_TOPIC"], config["KAFKA_DLQ_TOPIC"], config["KAFKA_GROUP_ID"]) == (
        "review.jobs.v1",
        "review.jobs.dlq.v1",
        "review-worker-v1",
    )
    assert config["THRIFT_HOST"] == "inference-service.review-dev-app.svc.cluster.local"
    assert config["KAFKA_SECURITY_PROTOCOL"] == "SSL"


def test_platform_defaults_match_local_k8s_platform_naming():
    docs = documents({"environment_id": "dev"})
    config = docs["ConfigMap", "review-backend"]["data"]
    assert docs["Deployment", "review-api"]["metadata"]["namespace"] == "dev-app"
    assert (config["KAFKA_TOPIC"], config["KAFKA_GROUP_ID"]) == ("dev.jobs.v1", "dev-worker")
    env = pod(docs["Deployment", "review-api"])["containers"][0]["env"]
    url = next(item["value"] for item in env if item["name"] == "DATABASE_URL")
    assert url == (
        "postgresql://$(DATABASE_USER)@dev-postgres-rw.dev-data.svc.cluster.local:5432/dev"
        "?sslmode=verify-full"
    )


def test_workloads_meet_restricted_pod_security_and_use_platform_identity():
    docs = documents()
    workloads = [doc for doc in docs.values() if doc["kind"] in {"Deployment", "Job"}]
    assert len(workloads) == 4
    for doc in workloads:
        spec = pod(doc)
        assert spec["serviceAccountName"] == "review-dev-app"
        assert spec["automountServiceAccountToken"] is False
        assert spec["securityContext"]["seccompProfile"] == {"type": "RuntimeDefault"}
        assert spec["securityContext"]["runAsNonRoot"] is True
        for container in spec["containers"]:
            security = container["securityContext"]
            assert security["allowPrivilegeEscalation"] is False
            assert security["capabilities"] == {"drop": ["ALL"]}
            assert security["readOnlyRootFilesystem"] is True
            assert container["image"] == DIGEST
            assert any(mount["mountPath"] == "/tmp" for mount in container["volumeMounts"])
            env = {item["name"]: item for item in container["env"]}
            assert env["PGPASSWORD"]["valueFrom"]["secretKeyRef"] == {
                "name": "review-dev-postgres-client",
                "key": "password",
            }
            assert "password" not in env["DATABASE_URL"]["value"]


def test_only_kafka_clients_get_kafka_access_and_the_right_identity():
    docs = documents()
    access = {
        name: pod_labels.get("local-k8s-platform/access-kafka")
        for (kind, name), doc in docs.items()
        if kind in {"Deployment", "Job"}
        for pod_labels in [doc["spec"]["template"]["metadata"]["labels"]]
    }
    assert access == {
        "review-migrate": None,
        "review-api": None,
        "outbox-relay": "true",
        "review-worker": "true",
    }
    secrets = {
        name: next(
            v["secret"]["secretName"]
            for v in pod(docs["Deployment", name])["volumes"]
            if v["name"] == "kafka"
        )
        for name in ("outbox-relay", "review-worker")
    }
    assert secrets == {
        "outbox-relay": "review-dev-kafka-producer-client",
        "review-worker": "review-dev-kafka-consumer-client",
    }


def test_worker_egress_targets_inference_service():
    docs = documents(inference_namespace="review-dev-inference", inference_port=9191)
    egress = docs["NetworkPolicy", "review-worker-inference"]["spec"]["egress"][0]
    assert egress["ports"] == [{"port": 9191, "protocol": "TCP"}]
    peer = egress["to"][0]
    assert peer["namespaceSelector"]["matchLabels"] == {
        "kubernetes.io/metadata.name": "review-dev-inference"
    }
    assert peer["podSelector"]["matchLabels"] == {"app": "inference-service"}


def test_local_tag_never_pulls_and_moving_tags_are_refused():
    docs = documents(image="review-backend:abc1234")
    assert pod(docs["Deployment", "review-api"])["containers"][0]["imagePullPolicy"] == "Never"
    for image in ("review-backend:latest", "review-backend", "ghcr.io/x/y@sha256:abc"):
        with pytest.raises(ValueError):
            documents(image=image)


@pytest.mark.parametrize(
    "raw",
    [
        {"environment_id": "Bad_Id"},
        {"environment_id": "dev", "kafka": {"enabled": False}},
        {"environment_id": "dev", "kafka": {"topics": ["only.one"]}},
    ],
)
def test_invalid_platform_configuration_is_refused(raw):
    with pytest.raises(ValueError):
        documents(raw)
