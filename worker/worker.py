import json
import os
import time
import signal
import sys
import redis

REDIS_URL        = os.getenv("REDIS_URL", "redis://localhost:6379")
FILA_PEDIDOS     = "fila:pedidos"
FILA_PROCESSADOS = "fila:processados"
HISTORICO_MAX    = 100   
BRPOP_TIMEOUT    = 5      

_running = True

def _handle_signal(sig, frame):
    global _running
    print(f"\n[worker] Sinal {sig} recebido — encerrando após iteração atual…")
    _running = False

signal.signal(signal.SIGTERM, _handle_signal)
signal.signal(signal.SIGINT,  _handle_signal)


def processar_pedido(pedido: dict) -> dict:
    time.sleep(0.5)

    pedido["status"]        = "processado"
    pedido["processado_em"] = time.time()
    pedido["duracao_ms"]    = 500

    return pedido

def main():
    print(f"[worker] Iniciando → conectando a {REDIS_URL}")

    while _running:
        try:
            r = redis.from_url(REDIS_URL, decode_responses=True)
            r.ping()
            print("[worker] Redis conectado — aguardando pedidos…")

            while _running:
                resultado = r.brpop(FILA_PEDIDOS, timeout=BRPOP_TIMEOUT)

                if resultado is None:
                    continue

                _, payload_raw = resultado

                try:
                    pedido = json.loads(payload_raw)
                except json.JSONDecodeError as exc:
                    print(f"[worker] payload inválido: {exc} — descartado")
                    continue

                pid = pedido.get("id", "?")
                print(f"[worker] Processando pedido {pid} "
                      f"(cliente: {pedido.get('cliente')}, "
                      f"total: R$ {pedido.get('total', 0):.2f})")

                try:
                    pedido_processado = processar_pedido(pedido)
                except Exception as exc:
                    print(f"[worker] Erro ao processar {pid}: {exc}")
                    pedido["status"] = "erro"
                    pedido["erro"]   = str(exc)
                    pedido_processado = pedido

                pipe = r.pipeline()
                pipe.lpush(FILA_PROCESSADOS, json.dumps(pedido_processado))
                pipe.ltrim(FILA_PROCESSADOS, 0, HISTORICO_MAX - 1)
                pipe.execute()

                status_resp = "feito" if pedido_processado["status"] == "processado" else "recusado"
                print(f"[worker] Pedido {status_resp} {pid} → {pedido_processado['status']}")

        except redis.exceptions.ConnectionError as exc:
            if not _running:
                break
            print(f"[worker] Sem conexão Redis: {exc} — tentando em 3 s…")
            time.sleep(3)
        except Exception as exc:
            if not _running:
                break
            print(f"[worker] Erro inesperado: {exc} — tentando em 3 s…")
            time.sleep(3)

    print("[worker] Encerrado.")
    sys.exit(0)


if __name__ == "__main__":
    main()
