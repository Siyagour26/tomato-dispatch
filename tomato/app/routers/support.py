from fastapi import APIRouter, Depends
from pydantic import BaseModel, Field

from ..security import User, current_user
from ..services import support

router = APIRouter(prefix="/api/support", tags=["support"])


class AskIn(BaseModel):
    question: str = Field(min_length=1, max_length=1000)
    order_id: str | None = None


@router.post("/ask", summary='Grounded support: "where is my order?", "why is it late?"')
async def ask(body: AskIn, user: User = Depends(current_user)):
    return await support.ask(user, body.question, body.order_id)
