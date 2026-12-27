from dataclasses import dataclass
from uuid import UUID

from ..chains import CHAINS, DEFERRED_CHAIN_IDS


class AdmissionError(Exception):
    pass


@dataclass(frozen=True, slots=True)
class AdmittedRun:
    id: UUID
    chains: tuple[str, ...]


def _opaque(value: object) -> object:
    return value


def validate_request(chains: tuple[str, ...], origin: str) -> tuple[str, ...]:
    if origin not in ("MANUAL", "SCHEDULED"):
        raise AdmissionError("INVALID_RUN_ORIGIN")
    known = {chain.id for chain in CHAINS}
    if not isinstance(_opaque(chains), tuple) or not 1 <= len(chains) <= 10:
        raise AdmissionError("INVALID_REQUESTED_CHAINS")
    for chain in chains:
        if not isinstance(_opaque(chain), str) or chain not in known:
            raise AdmissionError("INVALID_REQUESTED_CHAINS")
    if len(set(chains)) != len(chains):
        raise AdmissionError("INVALID_REQUESTED_CHAINS")
    if DEFERRED_CHAIN_IDS.intersection(chains):
        raise AdmissionError("SOURCE_DEFERRED")
    return tuple(sorted(chains))
