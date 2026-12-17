"""Render deploy/backend.yaml for one local-k8s-platform environment.

Reads the same environment JSON the platform CLI uses and derives every namespace, Service,
Secret and Kafka name exactly as local-k8s-platform/scripts/config.py does, so the backend
lands in the platform's application namespace and uses its PostgreSQL/Kafka handoff Secrets.
Prints manifests to stdout (or --output); it never contacts a cluster.
"""

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
TEMPLATE = ROOT / "deploy" / "backend.yaml"
DNS = re.compile(r"[a-z0-9](?:[a-z0-9-]*[a-z0-9])?")
SQL = re.compile(r"[a-z][a-z0-9_]{0,30}")
TOPIC = re.compile(r"[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?")
GROUP = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._-]*")
DIGEST_IMAGE = re.compile(r"[a-z0-9][a-z0-9./_:-]*@sha256:[0-9a-f]{64}")
LOCAL_IMAGE = re.compile(r"[a-z0-9][a-z0-9./_-]*:[A-Za-z0-9_][A-Za-z0-9._-]{0,127}")
ORIGIN = re.compile(r"https?://[A-Za-z0-9.-]+(?::[0-9]{1,5})?")
PLACEHOLDER = re.compile(r"\$\{([A-Z_]+)\}")


def _name(value, pattern, field, limit=63):
    if not isinstance(value, str) or len(value) > limit or not pattern.fullmatch(value):
        raise ValueError(f"{field} is not a valid name")
    return value


def platform_values(raw):
    """Derive backend inputs from a platform environment document (defaults as in config.py)."""
    env = _name(raw.get("environment_id"), DNS, "environment_id", 24)
    application = raw.get("application", {})
    sql_name = env.replace("-", "_")
    sql_name = sql_name if sql_name[0].isalpha() else f"app_{sql_name}"
    namespace = _name(application.get("namespace") or f"{env}-app", DNS, "application.namespace")
    service_account = _name(
        application.get("service_account") or f"{env}-app", DNS, "application.service_account"
    )
    database = _name(application.get("database") or sql_name, SQL, "application.database")
    postgres, kafka = raw.get("postgres", {}), raw.get("kafka", {})
    if postgres.get("enabled", True) is not True or kafka.get("enabled", True) is not True:
        raise ValueError("The backend needs both platform PostgreSQL and Kafka enabled")
    kafka_namespace = _name(kafka.get("namespace") or "kafka", DNS, "kafka.namespace")
    topics = kafka.get("topics") or [f"{env}.jobs.v1", f"{env}.jobs.dlq.v1"]
    if len(topics) != 2:
        raise ValueError("kafka.topics must list exactly the job topic, then the DLQ topic")
    topic, dlq = (_name(item, TOPIC, "kafka.topics") for item in topics)
    group = _name(kafka.get("consumer_group") or f"{env}-worker", GROUP, "kafka.consumer_group")
    data_namespace = f"{env}-data"
    return {
        "APP_NAMESPACE": namespace,
        "SERVICE_ACCOUNT": service_account,
        "VALIDATION_NAMESPACE": f"{env}-validation",
        "DATABASE": database,
        "POSTGRES_HOST": f"{env}-postgres-rw.{data_namespace}.svc.cluster.local",
        "POSTGRES_CLIENT_SECRET": f"{env}-postgres-client",
        "KAFKA_BOOTSTRAP": f"{env}-kafka-kafka-bootstrap.{kafka_namespace}.svc.cluster.local:9093",
        "KAFKA_PRODUCER_SECRET": f"{env}-kafka-producer-client",
        "KAFKA_CONSUMER_SECRET": f"{env}-kafka-consumer-client",
        "KAFKA_TOPIC": topic,
        "KAFKA_DLQ_TOPIC": dlq,
        "KAFKA_GROUP_ID": group,
    }


def image_values(image):
    if DIGEST_IMAGE.fullmatch(image):
        return {"IMAGE": image, "IMAGE_PULL_POLICY": "IfNotPresent"}
    if LOCAL_IMAGE.fullmatch(image) and not image.endswith(":latest"):
        # A tag loaded into the cluster (minikube image load/build); never pull a moving tag.
        return {"IMAGE": image, "IMAGE_PULL_POLICY": "Never"}
    raise ValueError("--image must be a registry digest reference or a non-latest local tag")


def render(raw, *, image, allowed_origin, release_sha, inference_namespace, inference_port):
    values = platform_values(raw) | image_values(image)
    if not ORIGIN.fullmatch(allowed_origin):
        raise ValueError("--allowed-origin must be a scheme://host[:port] origin")
    if not re.fullmatch(r"[0-9a-f]{7,64}", release_sha):
        raise ValueError("--release-sha must be a hexadecimal commit id")
    inference_namespace = inference_namespace or values["APP_NAMESPACE"]
    _name(inference_namespace, DNS, "--inference-namespace")
    if not 0 < inference_port < 65536:
        raise ValueError("--inference-port is out of range")
    values |= {
        "ALLOWED_ORIGIN": allowed_origin,
        "RELEASE_SHA": release_sha,
        "INFERENCE_NAMESPACE": inference_namespace,
        "INFERENCE_HOST": f"inference-service.{inference_namespace}.svc.cluster.local",
        "INFERENCE_PORT": str(inference_port),
    }
    template = TEMPLATE.read_text(encoding="utf-8")
    missing = sorted(set(PLACEHOLDER.findall(template)) - values.keys())
    if missing:
        raise ValueError(f"Template placeholders without values: {', '.join(missing)}")
    return PLACEHOLDER.sub(lambda match: values[match.group(1)], template)


def _head():
    result = subprocess.run(
        ["git", "rev-parse", "HEAD"], cwd=ROOT, capture_output=True, text=True, check=False
    )
    return result.stdout.strip() if result.returncode == 0 else ""


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--platform-config", type=Path, required=True)
    parser.add_argument("--image", required=True)
    parser.add_argument("--allowed-origin", default="http://localhost:8080")
    parser.add_argument("--release-sha", default=None)
    parser.add_argument("--inference-namespace", default=None)
    parser.add_argument("--inference-port", type=int, default=9091)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args(argv)
    try:
        raw = json.loads(args.platform_config.read_text(encoding="utf-8"))
        manifest = render(
            raw,
            image=args.image,
            allowed_origin=args.allowed_origin,
            release_sha=args.release_sha or _head(),
            inference_namespace=args.inference_namespace,
            inference_port=args.inference_port,
        )
    except (OSError, ValueError) as error:
        raise SystemExit(f"render_deploy: {error}") from None
    if args.output:
        args.output.write_text(manifest, encoding="utf-8")
    else:
        sys.stdout.write(manifest)


if __name__ == "__main__":
    main()
