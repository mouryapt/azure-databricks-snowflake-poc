import pytest
import sys
import os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from databricks.cluster_manager import (
    ClusterMode, RuntimeVersion, ClusterState, AutoTerminationMinutes,
    WorkerConfig, DatabricksCluster, ClusterManager
)
from pipelines.unity_catalog_manager import (
    CatalogType, PrivilegeType, SecurableType,
    GrantEntry, UnityCatalogObject, UnityCatalog
)


def make_worker_config(wtype="i3.xlarge", min_w=2, max_w=8):
    return WorkerConfig(wtype, min_w, max_w)

def make_cluster(cid="C1", cname="analytics-cluster", mode=ClusterMode.STANDARD,
                 runtime=RuntimeVersion.DBR_14, worker_config=None, state=ClusterState.RUNNING):
    wc = worker_config or make_worker_config()
    return DatabricksCluster(cid, cname, mode, runtime, wc, state)


def test_auto_termination_valid():
    a = AutoTerminationMinutes(60)
    assert a.value == 60

def test_auto_termination_min_boundary():
    a = AutoTerminationMinutes(10)
    assert a.value == 10

def test_auto_termination_max_boundary():
    a = AutoTerminationMinutes(120)
    assert a.value == 120

def test_auto_termination_invalid_low():
    with pytest.raises(ValueError):
        AutoTerminationMinutes(9)

def test_auto_termination_invalid_high():
    with pytest.raises(ValueError):
        AutoTerminationMinutes(121)

def test_worker_config_is_autoscaling():
    wc = make_worker_config(min_w=2, max_w=8)
    assert wc.is_autoscaling

def test_worker_config_not_autoscaling():
    wc = make_worker_config(min_w=4, max_w=4)
    assert not wc.is_autoscaling

def test_worker_config_is_large_cluster():
    wc = make_worker_config(min_w=5, max_w=10)
    assert wc.is_large_cluster

def test_worker_config_not_large_cluster():
    wc = make_worker_config(min_w=2, max_w=8)
    assert not wc.is_large_cluster

def test_worker_config_worker_range():
    wc = make_worker_config(min_w=2, max_w=8)
    assert wc.worker_range == 6

def test_cluster_is_high_concurrency():
    c = make_cluster(mode=ClusterMode.HIGH_CONCURRENCY)
    assert c.is_high_concurrency

def test_cluster_not_high_concurrency():
    c = make_cluster(mode=ClusterMode.STANDARD)
    assert not c.is_high_concurrency

def test_cluster_is_single_node():
    c = make_cluster(mode=ClusterMode.SINGLE_NODE)
    assert c.is_single_node

def test_cluster_is_running():
    c = make_cluster(state=ClusterState.RUNNING)
    assert c.is_running

def test_cluster_is_not_running():
    c = make_cluster(state=ClusterState.TERMINATED)
    assert not c.is_running

def test_cluster_is_terminated():
    c = make_cluster(state=ClusterState.TERMINATED)
    assert c.is_terminated

def test_cluster_is_autoscaling():
    wc = make_worker_config(min_w=2, max_w=8)
    c = make_cluster(worker_config=wc)
    assert c.is_autoscaling

def test_cluster_not_autoscaling():
    wc = make_worker_config(min_w=4, max_w=4)
    c = make_cluster(worker_config=wc)
    assert not c.is_autoscaling

def test_cluster_has_large_workers():
    wc = make_worker_config(min_w=5, max_w=10)
    c = make_cluster(worker_config=wc)
    assert c.has_large_workers

def test_cluster_not_large_workers():
    wc = make_worker_config(min_w=2, max_w=4)
    c = make_cluster(worker_config=wc)
    assert not c.has_large_workers

def test_cluster_spot_disabled_default():
    c = make_cluster()
    assert not c.is_spot_enabled

def test_cluster_spot_enabled():
    wc = make_worker_config()
    c = DatabricksCluster("C1", "spot-cluster", ClusterMode.STANDARD, RuntimeVersion.DBR_15, wc, ClusterState.RUNNING, True)
    assert c.is_spot_enabled

def test_cluster_manager_register_and_get():
    mgr = ClusterManager("MGR1")
    c = make_cluster("C1")
    mgr.register_cluster(c)
    assert mgr.get_cluster("C1") is c

def test_cluster_manager_duplicate_raises():
    mgr = ClusterManager("MGR1")
    mgr.register_cluster(make_cluster("C1"))
    with pytest.raises(ValueError):
        mgr.register_cluster(make_cluster("C1"))

def test_cluster_manager_running_clusters():
    mgr = ClusterManager("MGR1")
    c1 = make_cluster("C1", state=ClusterState.RUNNING)
    c2 = make_cluster("C2", state=ClusterState.TERMINATED)
    mgr.register_cluster(c1)
    mgr.register_cluster(c2)
    assert len(mgr.running_clusters) == 1

def test_cluster_manager_high_concurrency():
    mgr = ClusterManager("MGR1")
    c1 = make_cluster("C1", mode=ClusterMode.HIGH_CONCURRENCY)
    c2 = make_cluster("C2", mode=ClusterMode.STANDARD)
    mgr.register_cluster(c1)
    mgr.register_cluster(c2)
    assert len(mgr.high_concurrency_clusters) == 1

def test_cluster_manager_autoscaling_clusters():
    mgr = ClusterManager("MGR1")
    wc1 = make_worker_config(min_w=2, max_w=8)
    wc2 = make_worker_config(min_w=4, max_w=4)
    mgr.register_cluster(make_cluster("C1", worker_config=wc1))
    mgr.register_cluster(make_cluster("C2", worker_config=wc2))
    assert len(mgr.autoscaling_clusters) == 1

def test_cluster_manager_summary_keys():
    mgr = ClusterManager("MGR1")
    s = mgr.summary
    assert "manager_id" in s
    assert "total_clusters" in s
    assert "running" in s

def test_cluster_manager_get_none_missing():
    mgr = ClusterManager("MGR1")
    assert mgr.get_cluster("MISSING") is None

def make_grant(principal="data_team", priv=PrivilegeType.SELECT,
               sec_type=SecurableType.TABLE, sec_name="catalog.schema.orders"):
    return GrantEntry(principal, priv, sec_type, sec_name)

def test_grant_is_all_privileges():
    g = make_grant(priv=PrivilegeType.ALL_PRIVILEGES)
    assert g.is_all_privileges

def test_grant_not_all_privileges():
    g = make_grant(priv=PrivilegeType.SELECT)
    assert not g.is_all_privileges

def test_grant_is_read_only():
    g = make_grant(priv=PrivilegeType.SELECT)
    assert g.is_read_only

def test_grant_not_read_only():
    g = make_grant(priv=PrivilegeType.MODIFY)
    assert not g.is_read_only

def test_grant_affects_catalog():
    g = make_grant(sec_type=SecurableType.CATALOG)
    assert g.affects_catalog

def test_grant_not_affects_catalog():
    g = make_grant(sec_type=SecurableType.TABLE)
    assert not g.affects_catalog

def test_grant_affects_table():
    g = make_grant(sec_type=SecurableType.TABLE)
    assert g.affects_table

def make_uc_object(oid="O1", oname="orders", stype=SecurableType.TABLE,
                   catalog="main", schema="silver"):
    return UnityCatalogObject(oid, oname, stype, catalog, schema)

def test_uc_object_is_table():
    o = make_uc_object(stype=SecurableType.TABLE)
    assert o.is_table

def test_uc_object_is_view():
    o = make_uc_object(stype=SecurableType.VIEW)
    assert o.is_view

def test_uc_object_is_schema():
    o = make_uc_object(stype=SecurableType.SCHEMA)
    assert o.is_schema

def test_uc_object_is_catalog():
    o = make_uc_object(stype=SecurableType.CATALOG)
    assert o.is_catalog

def test_uc_object_full_name():
    o = make_uc_object(oname="orders", catalog="main", schema="silver")
    assert o.full_name == "main.silver.orders"

def test_unity_catalog_add_and_get_object():
    uc = UnityCatalog("UC1", "main", CatalogType.MANAGED)
    o = make_uc_object("O1")
    uc.add_object(o)
    assert uc.get_object("O1") is o

def test_unity_catalog_duplicate_object_raises():
    uc = UnityCatalog("UC1", "main", CatalogType.MANAGED)
    uc.add_object(make_uc_object("O1"))
    with pytest.raises(ValueError):
        uc.add_object(make_uc_object("O1"))

def test_unity_catalog_tables():
    uc = UnityCatalog("UC1", "main", CatalogType.MANAGED)
    uc.add_object(make_uc_object("O1", stype=SecurableType.TABLE))
    uc.add_object(make_uc_object("O2", stype=SecurableType.VIEW))
    assert len(uc.tables) == 1

def test_unity_catalog_views():
    uc = UnityCatalog("UC1", "main", CatalogType.MANAGED)
    uc.add_object(make_uc_object("O1", stype=SecurableType.VIEW))
    assert len(uc.views) == 1

def test_unity_catalog_schemas():
    uc = UnityCatalog("UC1", "main", CatalogType.MANAGED)
    uc.add_object(make_uc_object("O1", stype=SecurableType.SCHEMA))
    assert len(uc.schemas) == 1

def test_unity_catalog_add_grant():
    uc = UnityCatalog("UC1", "main", CatalogType.MANAGED)
    g = make_grant("analyst", PrivilegeType.SELECT, SecurableType.TABLE, "main.silver.orders")
    uc.add_grant(g)
    grants = uc.get_grants_for_principal("analyst")
    assert len(grants) == 1

def test_unity_catalog_duplicate_grant_raises():
    uc = UnityCatalog("UC1", "main", CatalogType.MANAGED)
    g = make_grant("analyst", PrivilegeType.SELECT, SecurableType.TABLE, "main.silver.orders")
    uc.add_grant(g)
    with pytest.raises(ValueError):
        uc.add_grant(make_grant("analyst", PrivilegeType.SELECT, SecurableType.TABLE, "main.silver.orders"))

def test_unity_catalog_all_privileges_grants():
    uc = UnityCatalog("UC1", "main", CatalogType.MANAGED)
    uc.add_grant(make_grant("admin", PrivilegeType.ALL_PRIVILEGES, SecurableType.CATALOG, "main"))
    uc.add_grant(make_grant("analyst", PrivilegeType.SELECT, SecurableType.TABLE, "main.silver.orders"))
    assert len(uc.all_privileges_grants) == 1

def test_unity_catalog_readonly_grants():
    uc = UnityCatalog("UC1", "main", CatalogType.MANAGED)
    uc.add_grant(make_grant("reader", PrivilegeType.SELECT, SecurableType.TABLE, "main.silver.orders"))
    assert len(uc.readonly_grants) == 1

def test_unity_catalog_summary_keys():
    uc = UnityCatalog("UC1", "main", CatalogType.MANAGED)
    s = uc.summary
    assert "catalog_id" in s
    assert "total_objects" in s
    assert "total_grants" in s

def test_unity_catalog_external_type():
    uc = UnityCatalog("UC1", "ext_catalog", CatalogType.EXTERNAL)
    assert uc.catalog_type == CatalogType.EXTERNAL

def test_runtime_version_enum():
    assert RuntimeVersion.DBR_15.value == "DBR_15"

def test_catalog_type_delta_sharing():
    assert CatalogType.DELTA_SHARING.value == "DELTA_SHARING"

def test_privilege_type_use_schema():
    assert PrivilegeType.USE_SCHEMA.value == "USE_SCHEMA"
