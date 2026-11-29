"""Bounded numeric paths with typed segments; legacy dotted paths are never guessed."""
import json
import math

from compact_behavior.extract import canonical, digest

VERSION = "userid-numeric-paths-1"
PREFIX = "np1:"


def path_key(segments):
    return PREFIX + digest([VERSION, segments])


def descriptor(segments):
    display = "$" + "".join("[*]" if "array" in s else "[" + json.dumps(s["key"], ensure_ascii=False) + "]"
                            for s in segments)
    if len(display) > 512:
        display = display[:430] + "…#" + path_key(segments)[4:]
    return dict(segments=segments, display=display)


def extract(value):
    numbers = {}
    paths = {}
    reasons = set()
    nodes = 0

    def walk(node, segments, depth):
        nonlocal nodes
        nodes += 1
        if nodes > 8192:
            reasons.add("NODE_LIMIT"); return
        if depth > 16:
            reasons.add("DEPTH_LIMIT"); return
        if isinstance(node, dict):
            if node.get("binary_content_omitted") is True:
                reasons.add("BINARY_CONTENT_OMITTED"); return
            for name, child in sorted(node.items()):
                if len(name) > 4096:
                    reasons.add("NUMERIC_PATH_STORAGE_LIMIT"); continue
                walk(child, segments + [dict(key=name)], depth+1)
                if nodes > 8192: break
        elif isinstance(node, list):
            if len(node) > 512: reasons.add("ARRAY_LIMIT")
            for child in node[:512]:
                walk(child, segments + [dict(array=True)], depth+1)
                if nodes > 8192: break
        elif isinstance(node, (int, float)) and not isinstance(node, bool):
            try:
                finite = math.isfinite(node)
            except OverflowError:
                finite = False
            if not finite:
                reasons.add("NONFINITE_NUMBER"); return
            key = path_key(segments)
            if key not in numbers:
                if len(numbers) >= 128:
                    reasons.add("NUMERIC_PATH_LIMIT"); return
                paths[key] = descriptor(segments)
                numbers[key] = []
            numbers[key].append(node)

    walk(value, [], 0)
    numeric = {}
    for key, values in sorted(numbers.items()):
        try:
            total = math.fsum(values)
        except OverflowError:
            reasons.add("NUMERIC_OVERFLOW"); continue
        if not math.isfinite(total):
            reasons.add("NUMERIC_OVERFLOW"); continue
        numeric[key] = dict(count=len(values), min=min(values), max=max(values), sum=total,
                            mean=total/len(values), values_hash=digest(sorted(values)))
    paths = {k: paths[k] for k in numeric}
    if len(canonical([numeric, paths]).encode("utf-8")) > 131072:
        numeric = {}; paths = {}; reasons.add("NUMERIC_PATH_STORAGE_LIMIT")
    return dict(version=VERSION, paths=paths, numeric=numeric, complete=not reasons, reasons=sorted(reasons))


def valid_catalog(catalog, numeric):
    if not isinstance(catalog, dict) or catalog.get("version") != VERSION:
        return False
    paths = catalog.get("paths")
    return (isinstance(paths, dict) and set(paths) == set(numeric)
            and all(key == path_key(value["segments"]) and value == descriptor(value["segments"])
                    for key, value in paths.items()))


def selected(entries):
    """Retained raw payloads can be upgraded; ambiguous historical summaries cannot."""
    values = {}
    for entry in entries:
        metadata = entry.get("userid_numeric_v1")
        if metadata is None and entry.get("representation") == "FULL_VALUE_V1":
            metadata = extract(entry["value"])
        values.setdefault(entry.get("value_hash"), []).append(metadata)
    if len(values) != 1:
        return None
    variants = next(iter(values.values()))
    # A fresh exact capture can accompany a historical, unversioned fragment.
    known = [v for v in variants if v is not None]
    if not known or any(canonical(v) != canonical(known[0]) for v in known):
        return None
    result = known[0]
    return result if valid_catalog(result, result.get("numeric", {})) else None
