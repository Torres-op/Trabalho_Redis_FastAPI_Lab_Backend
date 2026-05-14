import asyncio
import json
import os
import time
import uuid
from contextlib import asynccontextmanager
from typing import Any

import redis.asyncio as aioredis
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel

REDIS_URL  = os.getenv("REDIS_URL",  "redis://localhost:6379")
CACHE_TTL  = int(os.getenv("CACHE_TTL",  "30"))  
RATE_LIMIT = int(os.getenv("RATE_LIMIT", "10"))   

redis_pool: aioredis.Redis | None = None

@asynccontextmanager
async def lifespan(app: FastAPI):
    global redis_pool
    redis_pool = aioredis.from_url(REDIS_URL, decode_responses=True)
    print(f"[startup] Redis conectado → {REDIS_URL}")
    yield
    await redis_pool.aclose()
    print("[shutdown] Pool Redis encerrado")


app = FastAPI(
    title="Tabalho Redis",
    description="Cache · Fila · Rate-Limit com Redis + FastAPI",
    version="1.0.0",
    lifespan=lifespan,
)

WINDOW_SECONDS = 60  

@app.middleware("http")
async def rate_limit_middleware(request: Request, call_next):
    ip      = request.client.host
    window  = int(time.time()) // WINDOW_SECONDS        
    key     = f"rate:{ip}:{window}"

    count = await redis_pool.incr(key)
    if count == 1:     
        await redis_pool.expire(key, WINDOW_SECONDS)

    remaining = max(0, RATE_LIMIT - count)
    reset_at  = (window + 1) * WINDOW_SECONDS 

    if count > RATE_LIMIT:
        return JSONResponse(
            status_code=429,
            content={
                "detail": "Rate limit excedido",
                "limit":     RATE_LIMIT,
                "window_s":  WINDOW_SECONDS,
                "retry_after": reset_at - int(time.time()),
            },
            headers={
                "X-RateLimit-Limit":     str(RATE_LIMIT),
                "X-RateLimit-Remaining": "0",
                "X-RateLimit-Reset":     str(reset_at),
                "Retry-After":           str(reset_at - int(time.time())),
            },
        )

    response = await call_next(request)
    response.headers["X-RateLimit-Limit"]     = str(RATE_LIMIT)
    response.headers["X-RateLimit-Remaining"] = str(remaining)
    response.headers["X-RateLimit-Reset"]     = str(reset_at)
    return response

def _fake_db_fetch(produto_id: int) -> dict:
    time.sleep(0.2)
    catalogo = {
        1: {"nome": "Teclado Mecânico",  "preco": 349.90},
        2: {"nome": "Mouse Gamer",  "preco": 129.90},
        3: {"nome": "Monitor 27 Gamer\"",      "preco": 1899.00},
    }
    item = catalogo.get(produto_id)
    if not item:
        raise KeyError(f"Produto {produto_id} não encontrado")
    return item


@app.get("/produtos/{produto_id}")
async def get_produto(produto_id: int, response: Response):
    cache_key = f"cache:produto:{produto_id}"

    cached = await redis_pool.get(cache_key)
    if cached:
        response.headers["X-Cache"]   = "HIT"
        response.headers["X-TTL"]     = str(await redis_pool.ttl(cache_key))
        return {"source": "cache", **json.loads(cached)}

    try:
        dados = await asyncio.to_thread(_fake_db_fetch, produto_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))

    await redis_pool.setex(cache_key, CACHE_TTL, json.dumps(dados))

    response.headers["X-Cache"] = "MISS"
    response.headers["X-TTL"]   = str(CACHE_TTL)
    return {"source": "db", **dados}


@app.delete("/produtos/{produto_id}/cache")
async def invalidar_cache(produto_id: int):
    deleted = await redis_pool.delete(f"cache:produto:{produto_id}")
    return {"invalidado": bool(deleted), "produto_id": produto_id}

FILA_PEDIDOS = "fila:pedidos"
FILA_PROCESSADOS = "fila:processados" 

class PedidoIn(BaseModel):
    cliente: str
    items: list[str]
    total: float

@app.post(
    "/pedidos",
    status_code=202
)
async def criar_pedido(pedido: PedidoIn):
    payload = {
        "id":        str(uuid.uuid4()),
        "cliente":   pedido.cliente,
        "items":     pedido.items,
        "total":     pedido.total,
        "criado_em": time.time(),
        "status":    "pendente",
    }
    await redis_pool.lpush(FILA_PEDIDOS, json.dumps(payload))
    comprimento = await redis_pool.llen(FILA_PEDIDOS)

    return {
        "mensagem":        "Pedido enfileirado com sucesso",
        "pedido_id":       payload["id"],
        "fila_pendentes":  comprimento,
    }


@app.get("/pedidos/status")
async def status_filas():
    pendentes    = await redis_pool.llen(FILA_PEDIDOS)
    processados  = await redis_pool.llen(FILA_PROCESSADOS)
    ultimos_raw  = await redis_pool.lrange(FILA_PROCESSADOS, 0, 4)
    ultimos      = [json.loads(p) for p in ultimos_raw]

    return {
        "fila_pendentes":       pendentes,
        "total_processados":    processados,
        "ultimos_processados":  ultimos,
    }

@app.get("/rate-limit/info")
async def info_rate_limit(request: Request):
    ip     = request.client.host
    window = int(time.time()) // WINDOW_SECONDS
    key    = f"rate:{ip}:{window}"

    count  = int(await redis_pool.get(key) or 0)
    ttl    = await redis_pool.ttl(key)

    return {
        "ip":              ip,
        "janela_atual":    window,
        "chave_redis":     key,
        "requisicoes":     count,
        "limite":          RATE_LIMIT,
        "restantes":       max(0, RATE_LIMIT - count),
        "reset_em_s":      ttl,
    }

@app.get("/health", tags=["Infra"])
async def health():
    pong = await redis_pool.ping()
    return {"status": "ok", "redis": pong}
