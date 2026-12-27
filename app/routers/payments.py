from __future__ import annotations

from fastapi import APIRouter, Header, Request

from app.services.payments import handle_webhook

router = APIRouter(prefix="/api/payments", tags=["payments"])


@router.post("/webhook", summary="Signed payment-provider webhook")
async def payment_webhook(request: Request, x_signature: str | None = Header(default=None, alias="X-Signature")):
    """`X-Signature: t=<unix>,v1=<hex HMAC-SHA256(WEBHOOK_SECRET, "<t>.<raw body>")>`.

    * bad / missing signature -> 401 INVALID_SIGNATURE / MISSING_SIGNATURE
    * timestamp older than 5 minutes (replay) -> 401 SIGNATURE_EXPIRED
    * same event `id` delivered again -> 200 `{"duplicate": true}` and nothing changes
    """
    raw = await request.body()  # verify over the exact bytes received, never re-serialised JSON
    return await handle_webhook(raw, x_signature)
