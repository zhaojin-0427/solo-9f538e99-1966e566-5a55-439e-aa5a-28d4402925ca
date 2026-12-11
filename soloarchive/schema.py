"""Per-channel field registry.

A channel owns an append-only schema of registered proto3 field paths.  Field
kinds are the four supported types:

* ``int``     — varint (wire 0)
* ``string``  — UTF-8 length-delimited (wire 2)
* ``bytes``   — raw length-delimited (wire 2)
* ``message`` — nested sub-message (wire 2), with child fields

Paths are dotted field numbers (``"2.9"`` means root field 2 -> child 9).
Re-registering an existing path with a *different type* (or an explicit
different name) is a conflict (HTTP 409).  Referencing an unknown channel or
an unregistered data path is HTTP 404 at the API layer.
"""

from __future__ import annotations

import threading
from dataclasses import dataclass, field
from typing import Optional

from .wire import (
    MAX_DOTTED_PATH_LEN,
    MAX_FIELD_NUMBER,
    REASON_BAD_PARAMS,
    REASON_BAD_FIELD_NUMBER,
    WireError,
    parse_dotted_path,
)

TYPE_ALIASES = {
    "int": "int", "integer": "int", "varint": "int", "int64": "int",
    "uint64": "int", "uint32": "int", "int32": "int", "long": "int",
    "string": "string", "str": "string", "text": "string",
    "utf8": "string", "utf-8": "string", "utf_8": "string",
    "bytes": "bytes", "byte": "bytes", "binary": "bytes", "blob": "bytes",
    "message": "message", "msg": "message", "submessage": "message",
    "sub_message": "message", "nested": "message", "struct": "message",
}

TYPE_LABEL_CN = {
    "int": "整型",
    "string": "UTF-8 串",
    "bytes": "字节串",
    "message": "子消息",
}


class SchemaConflict(Exception):
    """Raised when an existing field number/path is redefined differently."""

    def __init__(self, path: str, existing: str, incoming: str):
        self.path = path
        self.existing = existing
        self.incoming = incoming
        super().__init__(
            f"字段路径 {path} 已登记为{TYPE_LABEL_CN.get(existing, existing)}，"
            f"不能改旧号重登为{TYPE_LABEL_CN.get(incoming, incoming)}（改旧号冲突）")


def normalize_type(raw) -> str:
    if not isinstance(raw, str):
        raise WireError(REASON_BAD_PARAMS,
                        f"坏参：字段类型必须是字符串，收到 {raw!r}")
    key = raw.strip().lower().replace("-", "_")
    if key not in TYPE_ALIASES:
        raise WireError(
            REASON_BAD_PARAMS,
            f"坏参：未知字段类型 {raw!r}；支持 int / string / bytes / message",
            allowed=["int", "string", "bytes", "message"])
    return TYPE_ALIASES[key]


@dataclass
class FieldNode:
    number: int
    type: str
    name: str = ""
    parent_path: str = ""
    children: dict[int, "FieldNode"] = field(default_factory=dict)

    @property
    def path(self) -> str:
        return f"{self.parent_path}.{self.number}" if self.parent_path else str(self.number)

    def descriptor(self) -> dict:
        d = {
            "number": self.number,
            "path": self.path,
            "name": self.name,
            "type": self.type,
            "type_cn": TYPE_LABEL_CN[self.type],
        }
        if self.children:
            d["fields"] = [c.descriptor()
                           for c in sorted(self.children.values(),
                                           key=lambda n: n.number)]
        return d

    def children_map(self) -> dict:
        return {
            num: {"path": node.path, "type": node.type,
                  "children_map": node.children_map()}
            for num, node in self.children.items()
        }


class SchemaRegistry:
    """Thread-safe append-only registry for one channel."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.roots: dict[int, FieldNode] = {}

    # -- serialization -----------------------------------------------------

    def to_state(self) -> list[dict]:
        with self._lock:
            return [n.descriptor() for n in sorted(self.roots.values(),
                                                   key=lambda n: n.number)]

    @classmethod
    def from_state(cls, tree: list[dict]) -> "SchemaRegistry":
        reg = cls()
        for desc in tree or []:
            reg.register(desc)
        return reg

    def root_children_map(self) -> dict:
        with self._lock:
            return {num: {"path": node.path, "type": node.type,
                          "children_map": node.children_map()}
                    for num, node in self.roots.items()}

    def flat_paths(self) -> dict[str, dict]:
        out: dict[str, dict] = {}

        def walk(node: FieldNode) -> None:
            out[node.path] = node.descriptor()
            for child in node.children.values():
                walk(child)

        with self._lock:
            for node in self.roots.values():
                walk(node)
        return out

    def get_path_parts(self, parts: list[int]) -> Optional[FieldNode]:
        with self._lock:
            node: Optional[FieldNode] = None
            children = self.roots
            for number in parts:
                node = children.get(number)
                if node is None:
                    return None
                children = node.children
            return node

    def has_path_str(self, path_str: str) -> bool:
        return self.get_path_parts(parse_dotted_path(path_str)) is not None

    # -- registration ------------------------------------------------------

    @staticmethod
    def _desc_number(desc: dict):
        number = desc.get("number", desc.get("field", desc.get("id")))
        path = desc.get("path")
        if number is None and path is not None and "." in str(path):
            number = str(path).split(".")[-1]
        if number is None:
            return None
        try:
            return int(number)
        except (TypeError, ValueError):
            raise WireError(REASON_BAD_FIELD_NUMBER,
                            f"坏字段号：{number!r} 不是整数")

    def register(self, desc: dict, parent: Optional[FieldNode] = None) -> FieldNode:
        """Register one descriptor (flat number, dotted path, or tree)."""
        if not isinstance(desc, dict):
            raise WireError(REASON_BAD_PARAMS,
                            f"坏参：字段描述必须是对象，收到 {type(desc).__name__}")

        path = desc.get("path")
        # Dotted path at the top level: make sure every ancestor exists as a
        # message node, then register the final segment under its parent.
        if parent is None and path is not None and "." in str(path):
            parts = parse_dotted_path(str(path))
            if len(parts) > MAX_DOTTED_PATH_LEN:
                raise WireError(REASON_BAD_PARAMS, "点号路径层数超过上限")
            children = self.roots
            ancestor_parent_path = ""
            cur_parent: Optional[FieldNode] = None
            for number in parts[:-1]:
                node = children.get(number)
                if node is None:
                    node = FieldNode(number=number, type="message", name="",
                                     parent_path=ancestor_parent_path)
                    children[number] = node
                elif node.type != "message":
                    raise SchemaConflict(node.path, node.type, "message")
                cur_parent = node
                children = node.children
                ancestor_parent_path = node.path
            return self._register_node(parts[-1], desc, cur_parent)

        number = self._desc_number(desc)
        if number is None:
            raise WireError(REASON_BAD_PARAMS,
                            "坏参：字段描述缺少 number 或 path")
        if not (1 <= number <= MAX_FIELD_NUMBER):
            raise WireError(REASON_BAD_FIELD_NUMBER,
                            f"坏字段号：字段号 {number} 超出 1..{MAX_FIELD_NUMBER}")
        return self._register_node(number, desc, parent)

    def _register_node(self, number: int, desc: dict,
                       parent: Optional[FieldNode]) -> FieldNode:
        dtype = normalize_type(desc.get("type", desc.get("kind", desc.get("wire_type"))))
        name = str(desc.get("name", desc.get("field_name", "")) or "")
        if len(name) > 128:
            raise WireError(REASON_BAD_PARAMS, "坏参：字段名最长 128 字符")

        with self._lock:
            container = self.roots if parent is None else parent.children
            node = container.get(number)
            if node is not None:
                if node.type != dtype:
                    raise SchemaConflict(node.path, node.type, dtype)
                if node.name and name and node.name != name:
                    raise SchemaConflict(node.path, node.type, dtype)
                if name and not node.name:
                    node.name = name
            else:
                parent_path = parent.path if parent is not None else ""
                node = FieldNode(number=number, type=dtype, name=name,
                                 parent_path=parent_path)
                container[number] = node

            for child_desc in desc.get("fields") or desc.get("children") or []:
                self.register(child_desc, parent=node)
            return node

    def register_many(self, descriptors: list[dict]) -> dict:
        """Register a batch of descriptors; classify added vs unchanged."""
        added: list[str] = []
        unchanged: list[str] = []
        for desc in descriptors:
            if not isinstance(desc, dict):
                raise WireError(REASON_BAD_PARAMS, "坏参：fields 必须是对象数组")
            target_path = desc.get("path")
            if target_path is None:
                number = self._desc_number(desc)
                target_path = str(number) if number is not None else ""
            existed = False
            if target_path:
                try:
                    existed = self.has_path_str(str(target_path))
                except WireError:
                    existed = False
            node = self.register(desc)
            (unchanged if existed else added).append(node.path)
        return {"added": sorted(set(added)), "unchanged": sorted(set(unchanged)),
                "paths": sorted(self.flat_paths().keys(),
                                key=lambda p: [int(x) for x in p.split(".")])}
