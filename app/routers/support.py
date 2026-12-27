from __future__ import annotations

from fastapi import APIRouter, Depends

from app.schemas import SupportAskRequest
from app.security import Principal, require_roles
from app.services import support

router = APIRouter(prefix="/api/support", tags=["ai support"])


@router.post("/ask", summary="Ask the AI support agent about an order")
async def ask(body: SupportAskRequest, p: Principal = Depends(require_roles("customer"))):
    """e.g. `{"order_id": "ord_...", "question": "Where is my order?"}` or "Why is it late?".
    If `order_id` is omitted, the customer's latest active order is used. Answers are built only
    from tool results (order status, live tracking, timeline, delay diagnosis); `facts` and
    `tool_calls` in the response show exactly what the answer is grounded on."""
    return await support.ask(p, body.question, body.order_id)
