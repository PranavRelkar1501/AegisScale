from __future__ import annotations

from fastapi import APIRouter

from ..controls import ControlsRow, merge_controls
from ..dependencies import NowDep, RepositoryDep
from ..schemas import OperatorControls, OperatorControlsPatch, OperatorControlsUpdate

router = APIRouter(prefix="/api/v1", tags=["controls"])


@router.get("/controls", response_model=OperatorControls)
async def get_controls(repo: RepositoryDep, now: NowDep) -> OperatorControls:
    """The operator knobs currently in effect (defaults if never set)."""
    return merge_controls(await repo.controls_rows(), now=now)


@router.put("/controls", response_model=OperatorControls)
async def put_controls(
    update: OperatorControlsUpdate, repo: RepositoryDep, now: NowDep
) -> OperatorControls:
    """Set both knobs. The daemon picks them up on its next 5 s tick."""
    controls = OperatorControls(**update.model_dump(), updated_at=now)
    await repo.write_controls(at=now, alpha=controls.alpha, auto_scaling=controls.auto_scaling)
    return controls


@router.patch("/controls", response_model=OperatorControls)
async def patch_controls(
    patch: OperatorControlsPatch, repo: RepositoryDep, now: NowDep
) -> OperatorControls:
    """Set only the knobs given; the others keep their stored values.

    Returns the controls now in effect. They are computed from the rows read
    before the write plus the new values, so the response does not depend
    on the store making its own write visible immediately.
    """
    existing = await repo.controls_rows()
    await repo.write_controls(at=now, alpha=patch.alpha, auto_scaling=patch.auto_scaling)
    written = ControlsRow(time=now, alpha=patch.alpha, auto_scaling=patch.auto_scaling)
    return merge_controls([*existing, written], now=now)
