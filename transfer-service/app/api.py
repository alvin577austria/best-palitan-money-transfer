import uuid

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.orm import Session

from shared.db import get_db
from shared.schemas import TransferCreateRequest, TransferListResponse, TransferResponse

from . import crud

router = APIRouter(prefix="/api/v1/transfers", tags=["transfers"])


@router.post("", response_model=TransferResponse, status_code=201)
def create_transfer(payload: TransferCreateRequest, db: Session = Depends(get_db)):
    if payload.sender_account == payload.receiver_account:
        raise HTTPException(400, "sender_account and receiver_account must differ")

    # Saves the transfer and its transfer.requested outbox event atomically;
    # the OutboxRelay (see main.py) publishes it to Kafka.
    return crud.create_transfer(db, payload)


@router.get("/{transfer_id}", response_model=TransferResponse)
def get_transfer(transfer_id: uuid.UUID, db: Session = Depends(get_db)):
    transfer = crud.get_transfer(db, transfer_id)
    if transfer is None:
        raise HTTPException(404, "transfer not found")
    return transfer


@router.get("", response_model=TransferListResponse)
def list_transfers(
    account: str | None = Query(default=None, description="filter by sender or receiver"),
    limit: int = Query(default=20, ge=1, le=100),
    offset: int = Query(default=0, ge=0),
    db: Session = Depends(get_db),
):
    items, total = crud.list_transfers(db, account, limit, offset)
    return TransferListResponse(items=items, count=total)
