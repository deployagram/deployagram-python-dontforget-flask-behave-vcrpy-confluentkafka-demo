"""Starts Kafka and the Schema Registry in Docker, on one network, through Testcontainers. Once per test run."""

from testcontainers.community.kafka import KafkaContainer
import time
import urllib.request

from testcontainers.core.container import DockerContainer
from testcontainers.core.network import Network

KAFKA_IMAGE = "confluentinc/cp-kafka:7.6.1"
# The Kafka address on the test network. The Collector, which is on that network, uses it.
KAFKA_NETWORK_BROKER = "kafka:9092"
REGISTRY_IMAGE = "confluentinc/cp-schema-registry:7.6.1"
REGISTRY_PORT = 8081


class KafkaStack:
    def __init__(self):
        self.network = Network()
        self.kafka = None
        self.registry = None

    def __enter__(self):
        self.network.create()
        try:
            self.kafka = KafkaContainer(image=KAFKA_IMAGE).with_network(self.network).with_network_aliases("kafka")
            self.kafka.start()
            self.registry = (
                DockerContainer(REGISTRY_IMAGE)
                .with_network(self.network)
                .with_network_aliases("schema-registry")
                .with_exposed_ports(REGISTRY_PORT)
                .with_env("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
                .with_env("SCHEMA_REGISTRY_LISTENERS", f"http://0.0.0.0:{REGISTRY_PORT}")
                .with_env("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS", "PLAINTEXT://kafka:9092")
            )
            self.registry.start()
            # Read the addresses now, while the stack starts. Later, a responses mock may be active, and Testcontainers
            # reads them over HTTP.
            self._bootstrap_servers = self.kafka.get_bootstrap_server()
            host = self.registry.get_container_host_ip()
            self._schema_registry_url = f"http://{host}:{self.registry.get_exposed_port(REGISTRY_PORT)}"
            self._wait_for_registry()
        except BaseException:
            self.close()
            raise
        return self

    def _wait_for_registry(self, attempts=60, required_successes=2):
        """The registry's first connection after it starts can be reset, so wait for several answers in a row."""
        successes = 0
        for _ in range(attempts):
            try:
                with urllib.request.urlopen(self.schema_registry_url + "/subjects", timeout=5) as response:
                    successes = successes + 1 if response.status == 200 else 0
            except OSError:
                successes = 0
            if successes >= required_successes:
                return
            time.sleep(1)
        raise RuntimeError("the Schema Registry did not answer")

    def __exit__(self, *exc_info):
        self.close()

    def close(self):
        for container in (self.registry, self.kafka):
            if container is not None:
                container.stop()
        self.network.remove()

    @property
    def bootstrap_servers(self) -> str:
        return self._bootstrap_servers

    @property
    def schema_registry_url(self) -> str:
        return self._schema_registry_url

