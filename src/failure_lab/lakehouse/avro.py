"""Reads the Avro files of Iceberg: manifest lists and manifests. Written from the specification.

An Avro file starts with its own schema, so nothing about Iceberg appears here. It only knows the
types and the compression that such files use, and refuses the others. It also refuses a file that
is not consumed to its last byte, because then something was misunderstood.
"""

import json
import struct
import zlib
from pathlib import Path

MAGIC = b"Obj\x01"


class Unsupported(ValueError):
    """Something that this reader was not written for. It does not guess."""


class Damaged(ValueError):
    """The file contradicts itself."""


class _Bytes:
    def __init__(self, content: bytes) -> None:
        self._content, self._at = content, 0

    def take(self, size: int) -> bytes:
        found = self._content[self._at : self._at + size]
        if size < 0 or len(found) < size:
            raise Damaged("the file ends too early")
        self._at += size
        return found

    def long(self) -> int:
        """Seven bits at a time, the lowest first. The sign is in the last bit."""
        number = shift = 0
        while True:
            byte = self.take(1)[0]
            number |= (byte & 0x7F) << shift
            shift += 7
            if byte < 0x80:
                return (number >> 1) ^ -(number & 1)
            if shift > 63:
                raise Damaged("a number has too many bytes")

    @property
    def left(self) -> int:
        return len(self._content) - self._at


def read(path: Path) -> tuple[dict[str, str], list[dict]]:
    """What the header says, and the records."""
    data = _Bytes(path.read_bytes())
    if data.take(4) != MAGIC:
        raise Damaged("this is not an Avro file")
    header = {key: value.decode() for key, value in _blocks(data, _entry)}
    codec, schema = header.get("avro.codec", "null"), json.loads(header["avro.schema"])
    if codec not in ("null", "deflate"):
        raise Unsupported(f"Avro with the compression {codec}")
    marker, names, records = data.take(16), {}, []
    while data.left:
        count, size = data.long(), data.long()
        block = data.take(size)
        inner = _Bytes(zlib.decompress(block, -15) if codec == "deflate" else block)
        records += [_value(schema, inner, names) for _ in range(count)]
        if inner.left:
            raise Damaged("a block has more than its records")
        if data.take(16) != marker:
            raise Damaged("a block does not end where it should")
    return header, records


def _entry(data: _Bytes) -> tuple[str, bytes]:
    return data.take(data.long()).decode(), data.take(data.long())


def _blocks(data: _Bytes, one) -> list:
    """Arrays and maps: blocks with a number of items each, until one has none."""
    found = []
    while count := data.long():
        if count < 0:  # then its size in bytes comes first
            count, _ = -count, data.long()
        found += [one(data) for _ in range(count)]
    return found


def _value(schema, data: _Bytes, names: dict):
    if isinstance(schema, list):  # one of these, and first the number of which one
        choice = data.long()
        if not 0 <= choice < len(schema):
            raise Damaged("a value has a type that the schema does not offer")
        return _value(schema[choice], data, names)
    if isinstance(schema, dict):
        kind = schema["type"]
        if kind == "record":
            names[schema["name"]] = schema
            return {field["name"]: _value(field["type"], data, names) for field in schema["fields"]}
        if kind == "array":
            return _blocks(data, lambda rest: _value(schema["items"], rest, names))
        if kind == "fixed":
            names[schema["name"]] = schema
            return data.take(schema["size"])
        return _value(kind, data, names)
    match schema:
        case "null":
            return None
        case "boolean":
            return data.take(1) == b"\x01"
        case "int" | "long":
            return data.long()
        case "float":
            return struct.unpack("<f", data.take(4))[0]
        case "double":
            return struct.unpack("<d", data.take(8))[0]
        case "bytes":
            return data.take(data.long())
        case "string":
            return data.take(data.long()).decode()
    if schema in names:
        return _value(names[schema], data, names)
    raise Unsupported(f"the Avro type {schema}")
