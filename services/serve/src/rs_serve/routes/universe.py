"""GET /v1/universe: the listings of one Universe snapshot."""

from datetime import date

from fastapi import APIRouter, HTTPException

from rs_domain import UniverseListing
from rs_query import universe_snapshot
from rs_serve.api import DatabaseSession, Envelope, ErrorBody, Meta

router = APIRouter()


class UniverseMeta(Meta):
    snapshot_date: date
    optionable_carried: bool


@router.get("/universe", responses={404: {"model": ErrorBody, "description": "No Universe snapshot"}})
async def get_universe(
    session: DatabaseSession, snapshot_date: date | None = None
) -> Envelope[tuple[UniverseListing, ...], UniverseMeta]:
    """Every listing of the Universe on `snapshot_date`, in symbol order; an omitted date
    is the latest snapshot.

    `optionable_carried` is true when a source of the optionable flag was unusable that
    night, so its names were carried over from the snapshot before.
    """
    snapshot = await universe_snapshot(session, snapshot_date)
    if snapshot is None:
        asked = f" for {snapshot_date}" if snapshot_date else ""
        raise HTTPException(404, f"no Universe snapshot stored{asked}")
    return Envelope(
        data=snapshot.listings,
        meta=UniverseMeta(
            as_of=snapshot.as_of,
            snapshot_date=snapshot.snapshot_date,
            optionable_carried=snapshot.optionable_carried,
        ),
    )
