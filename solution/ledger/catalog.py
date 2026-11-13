"""Workflow lead schemas and the disposition catalogue (read from assignment-a-data/schemas)."""
from __future__ import annotations

import csv
import hashlib
import json
from dataclasses import dataclass, field
from pathlib import Path

from .normalize import normalize_header

FIELD_TYPES = {"string", "phone", "date", "decimal", "enum"}


class CatalogError(ValueError):
    pass


@dataclass(frozen=True)
class Field:
    name: str
    type: str
    required: bool = False
    pii: bool = False
    reference: bool = False
    aliases: tuple[str, ...] = ()
    values: tuple[str, ...] = ()
    default: str | None = None


@dataclass(frozen=True)
class WorkflowSchema:
    workflow_id: str
    fields: tuple[Field, ...]
    sha256: str
    header_lookup: dict = field(hash=False, compare=False)  # normalised header -> field name

    @property
    def phone_field(self) -> Field:
        return next(f for f in self.fields if f.type == "phone")

    @property
    def reference_field(self) -> Field:
        return next(f for f in self.fields if f.reference)

    @classmethod
    def from_json(cls, raw: bytes) -> "WorkflowSchema":
        doc = json.loads(raw)
        fields = []
        for f in doc["fields"]:
            if f["type"] not in FIELD_TYPES:
                raise CatalogError(f"{doc['workflow_id']}.{f['name']}: unknown type {f['type']!r}")
            fields.append(Field(
                name=f["name"], type=f["type"], required=bool(f.get("required", False)),
                pii=bool(f.get("pii", False)), reference=bool(f.get("reference", False)),
                aliases=tuple(f.get("aliases", [])), values=tuple(f.get("values", [])),
                default=f.get("default"),
            ))
        if sum(f.type == "phone" for f in fields) != 1:
            raise CatalogError(f"{doc['workflow_id']}: schema needs exactly one phone field (lead identity)")
        if sum(f.reference for f in fields) != 1:
            raise CatalogError(f"{doc['workflow_id']}: schema needs exactly one reference field")
        lookup: dict[str, str] = {}
        for f in fields:  # schema order: an alias claimed by an earlier field wins
            for name in (f.name, *f.aliases):
                lookup.setdefault(normalize_header(name), f.name)
        return cls(doc["workflow_id"], tuple(fields), hashlib.sha256(raw).hexdigest(), lookup)


@dataclass(frozen=True)
class Disposition:
    workflow_id: str
    code: str
    label: str
    is_terminal: bool
    is_success: bool


def _parse_bool(v: str) -> bool:
    v = v.strip().lower()
    if v in ("true", "1", "yes"):
        return True
    if v in ("false", "0", "no"):
        return False
    raise CatalogError(f"bad boolean {v!r} in dispositions.csv")


@dataclass
class Catalog:
    schemas: dict[str, WorkflowSchema]
    dispositions: list[Disposition]

    @classmethod
    def load(cls, schema_dir: Path) -> "Catalog":
        schema_dir = Path(schema_dir)
        if not schema_dir.is_dir():
            raise CatalogError(f"schema directory not found: {schema_dir}")
        schemas = {}
        for p in sorted(schema_dir.glob("*.json")):
            s = WorkflowSchema.from_json(p.read_bytes())
            schemas[s.workflow_id] = s
        dispositions = []
        with open(schema_dir / "dispositions.csv", newline="", encoding="utf-8-sig") as fh:
            for row in csv.DictReader(fh):
                dispositions.append(Disposition(
                    row["workflow_id"].strip(), row["code"].strip(), row["label"].strip(),
                    _parse_bool(row["is_terminal"]), _parse_bool(row["is_success"])))
        return cls(schemas, dispositions)
