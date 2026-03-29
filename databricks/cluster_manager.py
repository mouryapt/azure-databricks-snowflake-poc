from enum import Enum
from dataclasses import dataclass, field
from typing import List, Dict, Optional


class ClusterMode(Enum):
    STANDARD = "STANDARD"
    HIGH_CONCURRENCY = "HIGH_CONCURRENCY"
    SINGLE_NODE = "SINGLE_NODE"


class RuntimeVersion(Enum):
    DBR_12 = "DBR_12"
    DBR_13 = "DBR_13"
    DBR_14 = "DBR_14"
    DBR_15 = "DBR_15"


class ClusterState(Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    RESTARTING = "RESTARTING"
    RESIZING = "RESIZING"
    TERMINATING = "TERMINATING"
    TERMINATED = "TERMINATED"
    ERROR = "ERROR"


@dataclass
class AutoTerminationMinutes:
    value: int

    def __post_init__(self):
        if not (10 <= self.value <= 120):
            raise ValueError(f"AutoTerminationMinutes must be between 10 and 120, got {self.value}")


@dataclass
class WorkerConfig:
    worker_type: str
    min_workers: int
    max_workers: int

    @property
    def is_autoscaling(self) -> bool:
        return self.min_workers != self.max_workers

    @property
    def is_large_cluster(self) -> bool:
        return self.max_workers >= 10

    @property
    def worker_range(self) -> int:
        return self.max_workers - self.min_workers


@dataclass
class DatabricksCluster:
    cluster_id: str
    cluster_name: str
    mode: ClusterMode
    runtime: RuntimeVersion
    worker_config: WorkerConfig
    state: ClusterState = ClusterState.RUNNING
    is_spot_enabled: bool = False

    @property
    def is_high_concurrency(self) -> bool:
        return self.mode == ClusterMode.HIGH_CONCURRENCY

    @property
    def is_single_node(self) -> bool:
        return self.mode == ClusterMode.SINGLE_NODE

    @property
    def is_running(self) -> bool:
        return self.state == ClusterState.RUNNING

    @property
    def is_terminated(self) -> bool:
        return self.state == ClusterState.TERMINATED

    @property
    def is_autoscaling(self) -> bool:
        return self.worker_config.is_autoscaling

    @property
    def has_large_workers(self) -> bool:
        return self.worker_config.is_large_cluster


@dataclass
class ClusterManager:
    manager_id: str
    _clusters: Dict[str, DatabricksCluster] = field(default_factory=dict)

    def register_cluster(self, cluster: DatabricksCluster) -> None:
        if cluster.cluster_id in self._clusters:
            raise ValueError(f"Cluster {cluster.cluster_id} already registered")
        self._clusters[cluster.cluster_id] = cluster

    def get_cluster(self, cluster_id: str) -> Optional[DatabricksCluster]:
        return self._clusters.get(cluster_id)

    @property
    def clusters(self) -> List[DatabricksCluster]:
        return list(self._clusters.values())

    @property
    def running_clusters(self) -> List[DatabricksCluster]:
        return [c for c in self._clusters.values() if c.is_running]

    @property
    def high_concurrency_clusters(self) -> List[DatabricksCluster]:
        return [c for c in self._clusters.values() if c.is_high_concurrency]

    @property
    def autoscaling_clusters(self) -> List[DatabricksCluster]:
        return [c for c in self._clusters.values() if c.is_autoscaling]

    @property
    def summary(self) -> dict:
        return {
            "manager_id": self.manager_id,
            "total_clusters": len(self._clusters),
            "running": len(self.running_clusters),
            "high_concurrency": len(self.high_concurrency_clusters),
            "autoscaling": len(self.autoscaling_clusters),
        }
