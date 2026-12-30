"""The small Avro reader, against files that are built here byte by byte. Needs no extra."""

import json
import random
import struct
import zlib

import pytest

from failure_lab.lakehouse.avro import MAGIC, Damaged, Unsupported, read

MARKER = bytes(range(16))


def number(value: int) -> bytes:
    value = (value << 1) ^ (value >> 63)
    found = bytearray()
    while value > 0x7F:
        found.append(value & 0x7F | 0x80)
        value >>= 7
    return bytes([*found, value])


def text(value: str | bytes) -> bytes:
    value = value.encode() if isinstance(value, str) else value
    return number(len(value)) + value


def file(schema, *blocks: tuple[int, bytes], codec: str | None = "null") -> bytes:
    about = {"avro.schema": json.dumps(schema)} | ({"avro.codec": codec} if codec else {})
    entries = b"".join(text(key) + text(value) for key, value in about.items())
    found = MAGIC + number(len(about)) + entries + number(0) + MARKER
    for count, block in blocks:
        if codec == "deflate":
            packer = zlib.compressobj(wbits=-15)
            block = packer.compress(block) + packer.flush()
        found += number(count) + number(len(block)) + block + MARKER
    return found


@pytest.fixture
def records(tmp_path):
    def of(content: bytes) -> list:
        path = tmp_path / "file.avro"
        path.write_bytes(content)
        return read(path)[1]

    return of


@pytest.mark.parametrize("codec", [None, "null", "deflate"])
def test_numbers_of_every_size(records, codec):
    rng = random.Random(1)
    edges = [0, -1, 1, 63, 64, -64, -65, 2**31 - 1, -(2**31), 2**63 - 1, -(2**63)]
    values = edges + [rng.randint(-(2**63), 2**63 - 1) for _ in range(500)]
    blocks = [
        (3, b"".join(map(number, values[:3]))),
        (len(values) - 3, b"".join(map(number, values[3:]))),
    ]
    assert records(file("long", *blocks, codec=codec)) == values


def test_every_type_that_manifests_use(records):
    schema = {
        "type": "record",
        "name": "all",
        "fields": [
            {"name": "yes", "type": "boolean"},
            {"name": "small", "type": "int"},
            {"name": "ratio", "type": "double"},
            {"name": "single", "type": "float"},
            {"name": "name", "type": "string"},
            {"name": "raw", "type": "bytes"},
            {"name": "eight", "type": {"type": "fixed", "name": "f8", "size": 8}},
            {"name": "maybe", "type": ["null", "long"]},
            {"name": "nothing", "type": ["null", "long"]},
            {"name": "days", "type": {"type": "int", "logicalType": "date"}},
            {"name": "many", "type": {"type": "array", "items": "long"}},
            {
                "name": "inner",
                "type": {"type": "record", "name": "in", "fields": [{"name": "a", "type": "int"}]},
            },
            {"name": "same", "type": "in"},
        ],
    }
    # The array comes in two blocks. The second one says how many bytes it has.
    array = number(2) + number(5) + number(6) + number(-1) + number(1) + number(7) + number(0)
    record = b"\x01" + number(-3) + struct.pack("<d", 0.1) + struct.pack("<f", 0.5) + text("é")
    record += text(b"\x00\xff") + b"12345678" + number(1) + number(9) + number(0) + number(-1)
    record += array + number(4) + number(5)
    assert records(file(schema, (1, record))) == [
        {
            "yes": True,
            "small": -3,
            "ratio": 0.1,
            "single": 0.5,
            "name": "é",
            "raw": b"\x00\xff",
            "eight": b"12345678",
            "maybe": 9,
            "nothing": None,
            "days": -1,
            "many": [5, 6, 7],
            "inner": {"a": 4},
            "same": {"a": 5},
        }
    ]


def test_a_file_without_records(records):
    assert records(file("long")) == []


@pytest.mark.parametrize("codec", ["snappy", "zstandard", "bzip2"])
def test_other_compressions_are_refused(records, codec):
    with pytest.raises(Unsupported, match=codec):
        records(file("long", (1, number(1)), codec=codec))


@pytest.mark.parametrize("kind", ["enum", "map"])
def test_other_types_are_refused(records, kind):
    with pytest.raises(Unsupported, match=kind):
        records(
            file({"type": kind, "name": "x", "values": "long", "symbols": ["A"]}, (1, number(0)))
        )


def test_damaged_files_are_not_read_as_far_as_possible(records):
    whole = file("long", (2, number(1) + number(300)))
    assert records(whole) == [1, 300]
    for cut in range(len(whole) - 17, len(whole)):  # all of the last block
        with pytest.raises(Damaged):
            records(whole[:cut])
    with pytest.raises(Damaged, match="not an Avro file"):
        records(b"PAR1" + whole[4:])
    with pytest.raises(Damaged, match="does not end"):
        records(whole[:-1] + b"\xff")
    with pytest.raises(Damaged, match="more than its records"):
        records(file("long", (1, number(1) + number(300))))
    with pytest.raises(Damaged, match="too early"):
        records(file("long", (3, number(1) + number(300))))
    with pytest.raises(Damaged, match="too many bytes"):
        records(file("long", (1, b"\xff" * 11)))
    with pytest.raises(Damaged, match="does not offer"):
        records(file(["null", "long"], (1, number(2))))
