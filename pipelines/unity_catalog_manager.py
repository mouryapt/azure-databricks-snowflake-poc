from enum import Enum
from dataclasses import dataclass, field
from typing import List, Dict, Optional, Tuple


class CatalogType(Enum):
    MANAGED = "MANAGED"
    EXTERNAL = "EXTERNAL"
    DELTA_SHARING = "DELTA_SHARING"
    SYSTEM = "SYSTEM"


class PrivilegeType(Enum):
    SELECT = "SELECT"
    MODIFY = "MODIFY"
    CREATE = "CREATE"
    CREATE_TABLE = "CREATE_TABLE"
    CREATE_VIEW = "CREATE_VIEW"
    CREATE_SCHEMA = "CREATE_SCHEMA"
    ALL_PRIVILEGES = "ALL_PRIVILEGES"
    USE_CATALOG = "USE_CATALOG"
    USE_SCHEMA = "USE_SCHEMA"


class SecurableType(Enum):
    CATALOG = "CATALOG"
    SCHEMA = "SCHEMA"
    TABLE = "TABLE"
    VIEW = "VIEW"
    FUNCTION = "FUNCTION"
    VOLUME = "VOLUME"


@dataclass
class GrantEntry:
    principal: str
    privilege: PrivilegeType
    securable_type: SecurableType
    securable_name: str

    @property
    def is_all_privileges(self) -> bool:
        return self.privilege == PrivilegeType.ALL_PRIVILEGES

    @property
    def is_read_only(self) -> bool:
        return self.privilege == PrivilegeType.SELECT

    @property
    def affects_catalog(self) -> bool:
        return self.securable_type == SecurableType.CATALOG

    @property
    def affects_table(self) -> bool:
        return self.securable_type == SecurableType.TABLE


@dataclass
class UnityCatalogObject:
    object_id: str
    object_name: str
    securable_type: SecurableType
    catalog_name: str
    schema_name: str

    @property
    def is_table(self) -> bool:
        return self.securable_type == SecurableType.TABLE

    @property
    def is_view(self) -> bool:
        return self.securable_type == SecurableType.VIEW

    @property
    def is_schema(self) -> bool:
        return self.securable_type == SecurableType.SCHEMA

    @property
    def is_catalog(self) -> bool:
        return self.securable_type == SecurableType.CATALOG

    @property
    def full_name(self) -> str:
        return f"{self.catalog_name}.{self.schema_name}.{self.object_name}"


@dataclass
class UnityCatalog:
    catalog_id: str
    catalog_name: str
    catalog_type: CatalogType
    _objects: Dict[str, UnityCatalogObject] = field(default_factory=dict)
    _grants: Dict[Tuple[str, str, str], GrantEntry] = field(default_factory=dict)

    def add_object(self, obj: UnityCatalogObject) -> None:
        if obj.object_id in self._objects:
            raise ValueError(f"Object {obj.object_id} already exists")
        self._objects[obj.object_id] = obj

    def get_object(self, object_id: str) -> Optional[UnityCatalogObject]:
        return self._objects.get(object_id)

    @property
    def objects(self) -> List[UnityCatalogObject]:
        return list(self._objects.values())

    @property
    def tables(self) -> List[UnityCatalogObject]:
        return [o for o in self._objects.values() if o.is_table]

    @property
    def views(self) -> List[UnityCatalogObject]:
        return [o for o in self._objects.values() if o.is_view]

    @property
    def schemas(self) -> List[UnityCatalogObject]:
        return [o for o in self._objects.values() if o.is_schema]

    def add_grant(self, grant: GrantEntry) -> None:
        key = (grant.principal, grant.privilege.value, grant.securable_name)
        if key in self._grants:
            raise ValueError(f"Grant already exists for {grant.principal} on {grant.securable_name}")
        self._grants[key] = grant

    def get_grants_for_principal(self, principal: str) -> List[GrantEntry]:
        return [g for g in self._grants.values() if g.principal == principal]

    @property
    def all_privileges_grants(self) -> List[GrantEntry]:
        return [g for g in self._grants.values() if g.is_all_privileges]

    @property
    def readonly_grants(self) -> List[GrantEntry]:
        return [g for g in self._grants.values() if g.is_read_only]

    @property
    def summary(self) -> dict:
        return {
            "catalog_id": self.catalog_id,
            "catalog_name": self.catalog_name,
            "catalog_type": self.catalog_type.value,
            "total_objects": len(self._objects),
            "tables": len(self.tables),
            "views": len(self.views),
            "schemas": len(self.schemas),
            "total_grants": len(self._grants),
            "all_privileges_grants": len(self.all_privileges_grants),
            "readonly_grants": len(self.readonly_grants),
        }
