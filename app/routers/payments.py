from typing import Annotated

from fastapi import APIRouter, Depends, Header, Request, status
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_db
from app.errors import AppError
from app.schemas import PaymentWebhookPayload, PaymentWebhookResponse
from app.services.payments import process_payment_webhook, verify_webhook_signature

router = APIRouter(prefix="/api/payments", tags=["payments"])
DbDep = Annotated[AsyncSession, Depends(get_db)]


@router.post("/webhook", response_model=PaymentWebhookResponse)
async def payment_webhook(
    request: Request,
    db: DbDep,
    x_signature: Annotated[str | None, Header(alias="X-Signature")] = None,
) -> PaymentWebhookResponse:
    """Verify HMAC-SHA256 signature on raw body and process payment event idempotently."""
    raw_body = await request.body()
    verify_webhook_signature(raw_body=raw_body, signature_header=x_signature)

    try:
        payload = PaymentWebhookPayload.model_validate_json(raw_body)
    except ValidationError as exc:
        raise AppError(
            code="VALIDATION_ERROR",
            message="Invalid payment webhook payload",
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            details=[
                {
                    "field": ".".join(str(p) for p in err.get("loc", ())),
                    "message": err.get("msg", "Invalid value"),
                }
                for err in exc.errors()
            ],
        ) from exc

    return await process_payment_webhook(db=db, payload=payload)
