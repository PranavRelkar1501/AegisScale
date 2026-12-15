from __future__ import annotations

from fastapi import APIRouter

from ..controls import merge_controls
from ..dependencies import NowDep, RepositoryDep
from ..schemas import OperatorControls, OperatorControlsUpdate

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
    await repo.write_controls(controls)
    return controls
