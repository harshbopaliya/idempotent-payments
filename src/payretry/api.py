"""HTTP layer: POST /v1/payments with an Idempotency-Key header (Stripe-style)."""

from __future__ import annotations

import os

from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse

from .psp import FakePSP
from .service import PaymentService


def create_app(service: PaymentService | None = None) -> FastAPI:
    service = service or PaymentService(os.environ.get("PAYMENTS_DB", "payments.db"), FakePSP(fault_rate=0.2))
    app = FastAPI(title="idempotent payments")
    app.state.service = service

    def reply(r) -> JSONResponse:
        headers = {}
        if r.replayed:
            headers["Idempotent-Replayed"] = "true"
        if r.retry_after_s is not None:
            headers["Retry-After"] = str(max(1, int(r.retry_after_s + 0.999)))
        return JSONResponse(r.body, status_code=r.status_code, headers=headers)

    @app.post("/v1/payments")
    async def create(request: Request, idempotency_key: str = Header(default=""),
                     x_merchant_id: str = Header(default="m_demo")) -> JSONResponse:
        body = await request.json()
        return reply(service.create_payment(x_merchant_id, idempotency_key, body))

    @app.get("/v1/payments/{payment_id}")
    def get(payment_id: str, x_merchant_id: str = Header(default="m_demo")) -> JSONResponse:
        return reply(service.get_payment(x_merchant_id, payment_id))

    return app
