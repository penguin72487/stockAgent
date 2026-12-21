"""Map a pair of receipt-ordered windows to immutable codec objects and positions.
Pure metadata. No reader authority or global content cache.
"""

from dataclasses import dataclass
import math, re


def need(ok, msg):
    if not ok:
        raise ValueError(msg)


def nonnegative(x):
    return type(x) is int and 0 <= x


def key(part):
    digest = part["sha256"]
    shape = part["shape"]
    stored = part["stored_shape"]
    codec = part["storage_format"]
    need(re.fullmatch("[0-9a-f]{64}", digest) and codec == "positive_zero_columns_npz_v1", "codec")
    need(
        len(shape) == len(stored) == 3
        and all(nonnegative(n) and n for n in shape)
        and all(nonnegative(n) for n in stored)
        and shape[:2] == stored[:2]
        and stored[-1] <= shape[-1],
        "extent",
    )
    need(
        nonnegative(part["bytes"])
        and part["bytes"]
        and nonnegative(part["serialized_bytes"])
        and part["uncompressed_bytes"] == 4 * math.prod(shape)
        and part["stored_value_bytes"] == 4 * math.prod(stored)
        and part["stored_column_bytes"] == 4 * stored[-1]
        and part["serialized_bytes"] >= part["stored_value_bytes"] + part["stored_column_bytes"],
        "size",
    )
    return (digest, codec, tuple(shape), tuple(stored), part["bytes"], part["serialized_bytes"])


@dataclass(frozen=True)
class Endpoint:
    manifest: dict
    rows: tuple
    order: tuple
    offset: int
    overlay: object
    base_width: int

    def dimensions(self):
        need(
            self.rows
            and self.order
            and nonnegative(self.offset)
            and all(nonnegative(n) for n in (*self.rows, *self.order))
            and len(set(self.order)) == len(self.order)
            and nonnegative(self.base_width),
            "selection",
        )
        shape = (
            len(self.rows),
            len(self.order),
            self.base_width
            + len(self.manifest["individual_channels"])
            + len(self.manifest["common_channels"]),
        )
        if self.overlay is not None:
            col = self.overlay["column"]
            values = self.overlay["values"]
            need(
                nonnegative(col)
                and col < shape[-1]
                and len(values) == shape[1]
                and all(
                    type(v) in (float, int) and math.isfinite(v) and abs(v) <= 3.4028234663852886e38
                    for v in values
                ),
                "overlay",
            )
        return shape

    def groups(self):
        self.dimensions()
        count = 0
        groups = {}
        wanted = [r + self.offset for r in self.rows]
        for piece in self.manifest["blocks"]:
            start = piece["start"]
            length, width, n = piece["shape"]
            need(
                nonnegative(start)
                and start == count
                and nonnegative(length)
                and length > 0
                and n == len(self.manifest["individual_channels"])
                and max(self.order) < width,
                "calendar",
            )
            count += length
            active = [(i, r - start) for i, r in enumerate(wanted) if start <= r < count]
            if not active:
                continue
            col = 0
            for block in piece["symbol_blocks"]:
                need(
                    nonnegative(block["symbol_start"])
                    and block["symbol_start"] == col
                    and block["shape"][0] == length
                    and block["shape"][2] == n,
                    "partition",
                )
                stamp = key(block)
                right = col + block["shape"][1]
                stocks = tuple((i, k - col) for i, k in enumerate(self.order) if col <= k < right)
                if stocks:
                    table = groups.setdefault((col, right, stocks), {})
                    for i, sub in active:
                        need(i not in table, "overlap")
                        table[i] = (stamp, block, sub)
                col = right
            need(col == width, "coverage")
        need(
            all(r < count for r in wanted)
            and sum(len(g[2]) for g in groups) == len(self.order)
            and all(len(x) == len(wanted) for x in groups.values()),
            "missing coordinates",
        )
        return groups


def plan(a, b):
    need(
        a.dimensions() == b.dimensions()
        and a.base_width == b.base_width
        and a.order == b.order
        and a.manifest["individual_channels"] == b.manifest["individual_channels"]
        and a.manifest["common_channels"] == b.manifest["common_channels"],
        "different axes",
    )
    ga, gb = a.groups(), b.groups()
    need(ga.keys() == gb.keys(), "different physical symbol partition")
    records = []
    single = both = raw = merged = original = read = peak = 0
    shared_rows = 0
    different_offsets = 0
    for group in ga:
        table = (ga[group], gb[group])
        sources = {}
        for side, items in enumerate(table):
            for code, part, _ in items.values():
                old = sources.setdefault((side, part["path"]), (code, part))
                need(old[0] == code, "same path with conflicting seal")
        for (code, part, off), (other, _, idx) in zip(
            [table[0][i] for i in range(len(a.rows))], [table[1][i] for i in range(len(b.rows))]
        ):
            if code == other:
                shared_rows += len(group[2])
                different_offsets += (off != idx) * len(group[2])
        by_code = {}
        for (side, _), (code, part) in sources.items():
            single += 1
            original += part["bytes"]
            raw += part["stored_value_bytes"]
            by_code.setdefault(code, (side, part))
        both += len(by_code)
        block_bytes = sum(
            v["stored_value_bytes"] + v["stored_column_bytes"] for j, v in by_code.values()
        )
        merged += sum(v["stored_value_bytes"] for j, v in by_code.values())
        read += sum(v["bytes"] for j, v in by_code.values())
        # One wave keeps only its decoded values/columns and a conservative codec workspace.
        wave = block_bytes + max(3 * v["serialized_bytes"] + v["bytes"] for j, v in by_code.values())
        peak = max(peak, wave)
        records.append((group, table, by_code))
    shape = a.dimensions()
    return records, dict(
        shape=shape,
        groups=len(records),
        endpoint_decodes=single,
        shared_decodes=both,
        encoded_pair=original,
        encoded_shared=read,
        decoded_pair=raw,
        decoded_shared=merged,
        wave_allowance=peak,
        positions_same_object=shared_rows,
        positions_same_object_different_offsets=different_offsets,
        nominal_dense_endpoint=4 * math.prod(shape),
        last_overlays=[a.overlay and a.overlay["column"], b.overlay and b.overlay["column"]],
    )
