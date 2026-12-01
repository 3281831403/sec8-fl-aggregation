"""Public smoke tests for the federated aggregation round."""

from __future__ import annotations

from flagg import (
    advance,
    clip_vector,
    new_context,
    parse_round,
    weight,
)


def _round(**over):
    raw = {
        "version": "fl-aggregation/1",
        "round": 1,
        "scale": 10,
        "clip": 100,
        "min_clients": 2,
        "clients": [
            {"client": "c1", "samples": 2, "vector": [3, 4]},
            {"client": "c2", "samples": 4, "vector": [6, 8]},
        ],
        "dropped": [],
    }
    raw.update(over)
    return raw


def test_public_version_must_match_exactly() -> None:
    assert parse_round(_round()) is not None
    assert parse_round(_round(version="fl-aggregation/1x")) is None


def test_public_zero_sample_clients_are_rejected() -> None:
    clients = [
        {"client": "c1", "samples": 0, "vector": [1, 2]},
        {"client": "c2", "samples": 4, "vector": [6, 8]},
    ]
    assert parse_round(_round(clients=clients)) is None


def test_public_client_names_must_be_unique() -> None:
    clients = [
        {"client": "c1", "samples": 2, "vector": [3, 4]},
        {"client": "c1", "samples": 4, "vector": [6, 8]},
    ]
    assert parse_round(_round(clients=clients)) is None


def test_public_clipping_shrinks_onto_the_radius() -> None:
    assert clip_vector([30, 40], 25) == [15, 20]
    assert clip_vector([30, 40], 50) == [30, 40]


def test_public_weight_is_per_million() -> None:
    assert weight({"samples": 3}, 12) == 250000