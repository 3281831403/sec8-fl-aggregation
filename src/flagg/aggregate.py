"""Federated aggregation round: envelope parsing, clipping, weighting and release stages."""

from __future__ import annotations

import copy
import hashlib
import json
import math
import string

STAGES = ("received", "parsed", "screened", "aggregated", "released")
VERSION = "fl-aggregation/1"
MAX_CLIENTS = 64
MAX_DIMS = 32
MAX_SAMPLES = 1_000_000
MAX_ABS_VALUE = 1_000_000
MAX_CLIP = 1_000_000
PER_MILLION = 1_000_000
_CLIENT_CHARS = frozenset(string.ascii_lowercase + string.digits + "-_.")


def _client_ok(name):
    if not isinstance(name, str) or not 1 <= len(name) <= 63:
        return False
    if name[0] in "-_." or name[-1] in "-_.":
        return False
    return all(ch in _CLIENT_CHARS for ch in name)


def _trunc_div(num, den):
    """Integer division truncated toward zero."""
    if num >= 0:
        return num // den
    return -((-num) // den)


def _vector_ok(vector):
    if not isinstance(vector, (list, tuple)) or not 1 <= len(vector) <= MAX_DIMS:
        return False
    for value in vector:
        if not isinstance(value, int) or isinstance(value, bool):
            return False
        if not -MAX_ABS_VALUE <= value <= MAX_ABS_VALUE:
            return False
    return True


def parse_round(raw):
    """Parse one aggregation round into a canonical record."""
    if not isinstance(raw, dict):
        return None
    # Clause 1: the manifest version must equal the agreed string in full.
    if raw.get("version") != VERSION:
        return None
    rnd = raw.get("round")
    if not isinstance(rnd, int) or isinstance(rnd, bool) or rnd < 1:
        return None
    scale = raw.get("scale")
    if not isinstance(scale, int) or isinstance(scale, bool) or not 1 <= scale <= 1000:
        return None
    clip = raw.get("clip")
    if not isinstance(clip, int) or isinstance(clip, bool) or not 1 <= clip <= MAX_CLIP:
        return None
    min_clients = raw.get("min_clients")
    if not isinstance(min_clients, int) or isinstance(min_clients, bool) or min_clients < 1:
        return None
    clients = raw.get("clients")
    if not isinstance(clients, list) or not 1 <= len(clients) <= MAX_CLIENTS:
        return None
    seen = set()
    folded = []
    for client in clients:
        if not isinstance(client, dict):
            return None
        name = client.get("client")
        # Clause 2: valid name and no duplicate within the manifest.
        if not _client_ok(name) or name in seen:
            return None
        seen.add(name)
        samples = client.get("samples")
        # Clause 2: sample count is in [1, 1_000_000].
        if not isinstance(samples, int) or isinstance(samples, bool) or not 1 <= samples <= MAX_SAMPLES:
            return None
        vector = client.get("vector")
        if not _vector_ok(vector):
            return None
        folded.append({"client": name, "samples": samples, "vector": list(vector)})
    dropped = raw.get("dropped")
    if dropped is None:
        dropped = []
    if not isinstance(dropped, list):
        return None
    dropped_names = []
    for name in dropped:
        # Clause 3: dropped names must be manifest clients, unique and valid.
        if not _client_ok(name) or name not in seen or name in dropped_names:
            return None
        dropped_names.append(name)
    # Clause 3: the dropout list must not cover every client.
    if len(dropped_names) >= len(folded):
        return None
    return {
        "version": VERSION,
        "round": rnd,
        "scale": scale,
        "clip": clip,
        "min_clients": min_clients,
        "clients": folded,
        "dropped": dropped_names,
    }


def clip_vector(values, bound):
    """Clip a vector onto the integer sphere of the given radius.

    Clause 4: compare the exact Euclidean norm with the radius via
    ``sum(v^2) <= bound^2``. When the norm exceeds the radius the vector is
    scaled by ``bound / norm`` and every component is truncated toward zero
    using exact integer arithmetic (no floating-point rounding). A radius of
    zero, a non-integer or an out-of-range value is invalid.
    """
    if not _vector_ok(values):
        return None
    if not isinstance(bound, int) or isinstance(bound, bool) or not 1 <= bound <= MAX_CLIP:
        return None
    sumsq = sum(value * value for value in values)
    if sumsq <= bound * bound:
        return list(values)
    clipped = []
    for value in values:
        # floor(|v| * b / sqrt(S)) == isqrt((|v|*b)^2 // S); restore sign.
        scaled = abs(value) * bound
        magnitude = math.isqrt((scaled * scaled) // sumsq)
        clipped.append(magnitude if value >= 0 else -magnitude)
    return clipped


def weight(update, total_samples):
    """Return one client's share in per-million units.

    Clause 5: weight = floor(samples * 1_000_000 / total_samples). The round
    is invalid when the total sample count is smaller than this client's.
    """
    if not isinstance(update, dict) or not isinstance(total_samples, int):
        return None
    if isinstance(total_samples, bool):
        return None
    samples = update.get("samples")
    if not isinstance(samples, int) or isinstance(samples, bool):
        return None
    if not 1 <= samples <= MAX_SAMPLES or total_samples < samples:
        return None
    return samples * PER_MILLION // total_samples


def aggregate(updates, policy=None):
    """Combine client updates: clip first, then sample-weight, then round.

    Clause 6: clipping is applied before the sample-weighted merge and the
    per-dimension accumulator is truncated toward zero against the total
    sample count. Inconsistent dimensions or duplicate client names invalidate
    the result.
    """
    if not isinstance(updates, (list, tuple)) or not updates:
        return None
    bound = MAX_CLIP
    if isinstance(policy, dict):
        clip = policy.get("clip")
        if isinstance(clip, int) and not isinstance(clip, bool) and 1 <= clip <= MAX_CLIP:
            bound = clip
    names = set()
    prepared = []
    dims = None
    for update in updates:
        if not isinstance(update, dict):
            return None
        name = update.get("client")
        samples = update.get("samples")
        vector = update.get("vector")
        if not _client_ok(name) or name in names:
            return None
        names.add(name)
        if not isinstance(samples, int) or isinstance(samples, bool) or not 1 <= samples <= MAX_SAMPLES:
            return None
        if not _vector_ok(vector):
            return None
        if dims is None:
            dims = len(vector)
        elif len(vector) != dims:
            return None
        # Clause 6 order: clip each update before weighting.
        clipped = clip_vector(vector, bound)
        if clipped is None:
            return None
        prepared.append(
            {
                "client": name,
                "samples": samples,
                "vector": clipped,
                "changed": clipped != list(vector),
            }
        )
    total = sum(item["samples"] for item in prepared)
    if total < 1:
        return None
    merged = []
    for index in range(dims):
        acc = sum(item["samples"] * item["vector"][index] for item in prepared)
        merged.append(_trunc_div(acc, total))
    weights = {
        item["client"]: weight({"samples": item["samples"]}, total)
        for item in prepared
    }
    return {
        "dims": dims,
        "vector": merged,
        "clients": len(prepared),
        "total_samples": total,
        "weights": weights,
        "clipped": sorted(item["client"] for item in prepared if item["changed"]),
    }


def evaluate_round(record, policy=None):
    """Screen one round against the active aggregation policy.

    Clause 7: the effective floor is the larger of the manifest floor and the
    policy floor. A client count exactly at the floor is admitted; only a
    count below it is rejected. The policy may additionally cap the dropout
    count and require an exact quantization scale; any mismatch rejects.
    """
    invalid = {"allowed": False, "reason": "invalid-round", "min_clients": 0}
    if not isinstance(record, dict):
        return invalid
    clients = record.get("clients")
    floor = record.get("min_clients")
    if not isinstance(clients, list) or not isinstance(floor, int) or isinstance(floor, bool):
        return invalid
    required = floor
    if isinstance(policy, dict):
        raise_to = policy.get("min_clients")
        if isinstance(raise_to, int) and not isinstance(raise_to, bool) and raise_to > required:
            required = raise_to
    # Equality with the floor must pass; strictly fewer clients are rejected.
    if len(clients) < required:
        return {"allowed": False, "reason": "min-clients", "min_clients": required}
    if isinstance(policy, dict):
        cap = policy.get("max_dropout")
        dropped = record.get("dropped") or []
        if isinstance(cap, int) and not isinstance(cap, bool) and len(dropped) > cap:
            return {"allowed": False, "reason": "too-many-dropped", "min_clients": required}
        want = policy.get("require_scale")
        if want is not None and want != record.get("scale"):
            return {"allowed": False, "reason": "scale-mismatch", "min_clients": required}
    return {"allowed": True, "reason": "ok", "min_clients": required}


def new_context():
    """Create a fresh aggregation context parked at the received stage."""
    return {
        "stage": "received",
        "round": None,
        "aggregated": None,
        "released": None,
        "audit": [],
        "checkpoint": {
            "stage": "received",
            "round": None,
            "aggregated": None,
            "released": None,
        },
    }


def _checkpoint(ctx):
    ctx["checkpoint"] = {
        "stage": ctx["stage"],
        "round": copy.deepcopy(ctx["round"]),
        "aggregated": copy.deepcopy(ctx["aggregated"]),
        "released": copy.deepcopy(ctx["released"]),
    }


def advance(ctx, stage, payload=None):
    """Move exactly one stage forward.

    Clause 8: stages run received -> parsed -> screened -> aggregated ->
    released, one step at a time. A skip forward, a replay of the current
    stage or a backward move is recorded as out-of-order and leaves the
    current state untouched.
    """
    if not isinstance(ctx, dict) or stage not in STAGES:
        return False
    current = STAGES.index(ctx["stage"]) if ctx.get("stage") in STAGES else -1
    if current < 0 or STAGES.index(stage) != current + 1:
        ctx["audit"].append("out-of-order:" + str(stage))
        return False
    if not isinstance(payload, dict):
        return False
    if stage == "parsed":
        ctx["round"] = copy.deepcopy(payload)
    elif stage == "aggregated":
        ctx["aggregated"] = copy.deepcopy(payload)
    elif stage == "released":
        ctx["released"] = copy.deepcopy(payload)
    ctx["stage"] = stage
    ctx["audit"].append("stage:" + stage)
    _checkpoint(ctx)
    return True


def rollback(ctx, reason="rollback"):
    """Restore the checkpoint of the most recent successful stage.

    Clause 9: rollback reinstates the last checkpointed stage and its data
    (as independent copies). A late rollback after release restores the
    released checkpoint, so an already published result is never rewritten
    or erased.
    """
    if not isinstance(ctx, dict):
        return None
    checkpoint = ctx.get("checkpoint")
    if isinstance(checkpoint, dict):
        ctx["stage"] = checkpoint.get("stage", "received")
        ctx["round"] = copy.deepcopy(checkpoint.get("round"))
        ctx["aggregated"] = copy.deepcopy(checkpoint.get("aggregated"))
        ctx["released"] = copy.deepcopy(checkpoint.get("released"))
    ctx["audit"].append("rollback:" + str(reason))
    return ctx


def _fingerprint(record, merged):
    # Clause 10: only the deciding fields participate; the submitted client
    # content is canonicalized by client name so submission order is irrelevant.
    payload = {
        "version": record.get("version"),
        "round": record.get("round"),
        "scale": record.get("scale"),
        "clip": record.get("clip"),
        "min_clients": record.get("min_clients"),
        "clients": [
            {"client": c["client"], "samples": c["samples"], "vector": list(c["vector"])}
            for c in sorted(record.get("clients") or [], key=lambda c: c["client"])
        ],
        "dropped": sorted(record.get("dropped") or []),
        "vector": list((merged or {}).get("vector") or []),
    }
    blob = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(blob.encode("utf-8")).hexdigest()


def run_aggregation(raw, policy=None):
    """Drive one round: parse, screen, aggregate, release."""
    ctx = new_context()

    def result(allowed, reason, fingerprint=None):
        released = ctx.get("released") or {}
        return {
            "round": (ctx.get("round") or {}).get("round"),
            "allowed": bool(allowed),
            "reason": reason,
            "stage": ctx["stage"],
            "vector": list(released.get("vector") or []),
            "fingerprint": fingerprint,
            "audit": list(ctx["audit"]),
        }

    record = parse_round(raw)
    if record is None:
        ctx["audit"].append("parse-failed")
        return result(False, "invalid-round")
    advance(ctx, "parsed", record)
    decision = evaluate_round(record, policy)
    if not decision["allowed"]:
        return result(False, decision["reason"], _fingerprint(record, None))
    dropped = set(record["dropped"])
    keep = [client for client in record["clients"] if client["client"] not in dropped]
    if not keep:
        ctx["audit"].append("screen-failed")
        return result(False, "no-clients", _fingerprint(record, None))
    advance(ctx, "screened", {"clients": [client["client"] for client in keep]})
    merged = aggregate(keep, {"clip": record["clip"]})
    if merged is None:
        ctx["audit"].append("aggregate-failed")
        return result(False, "invalid-updates", _fingerprint(record, None))
    advance(ctx, "aggregated", merged)
    advance(
        ctx,
        "released",
        {"vector": merged["vector"], "clients": merged["clients"]},
    )
    return result(True, "ok", _fingerprint(record, merged))
