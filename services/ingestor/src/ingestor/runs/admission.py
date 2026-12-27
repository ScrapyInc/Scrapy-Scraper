from dataclasses import dataclass
from typing import TypeGuard
from uuid import UUID

from ..chains import CHAINS, DEFERRED_CHAIN_IDS


class AdmissionError(Exception):
    pass


@dataclass(frozen=True, slots=True)
class AdmittedRun:
    id: UUID
    chains: tuple[str, ...]


def _is_object_tuple(value: object) -> TypeGuard[tuple[object, ...]]:
    return isinstance(value, tuple)


def validate_request(chains: object, origin: str) -> tuple[str, ...]:
    if origin not in ("MANUAL", "SCHEDULED"):
        raise AdmissionError("INVALID_RUN_ORIGIN")
    known = {chain.id for chain in CHAINS}
    if not _is_object_tuple(chains) or not 1 <= len(chains) <= 10:
        raise AdmissionError("INVALID_REQUESTED_CHAINS")
    validated: list[str] = []
    for chain in chains:
        if not isinstance(chain, str) or chain not in known:
            raise AdmissionError("INVALID_REQUESTED_CHAINS")
        validated.append(chain)
    if len(set(validated)) != len(validated):
        raise AdmissionError("INVALID_REQUESTED_CHAINS")
    if DEFERRED_CHAIN_IDS.intersection(validated):
        raise AdmissionError("SOURCE_DEFERRED")
    return tuple(sorted(validated))
