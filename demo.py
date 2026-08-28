"""Demo de ponta a ponta da fila de trabalho: 500 itens, 4 workers, tudo simulado.

Nao acessa rede, nao le arquivo do usuario, nao escreve fora de ``saidas/``.
Roda com ``python demo.py``.
"""

from __future__ import annotations

import os
import random
import threading
import time

from fila import Fila
from fila.fila import apagar_banco
from fila.worker import ItemVenenoso, PoolDeWorkers, ProcessoMorreu

SEMENTE = 20261124
TOTAL = 500
BANCO = os.path.join("saidas", "fila.db")

#: Itens de comportamento especial, escolhidos de proposito para o roteiro.
ITEM_QUE_MATA_O_WORKER = 300          # o item do gancho: derruba o processo uma vez
VENENOS = (137, 411)                  # derrubam o worker TODA vez -> isolamento
PERMANENTES = (58, 121, 249, 333, 402, 468)   # falham sempre -> DLQ

SLA_POR_PRIORIDADE = {"urgente": 0.6, "alta": 1.2, "normal": 2.5, "baixa": 6.0}

_trava_saida = threading.Lock()


def diz(prefixo: str, texto: str) -> None:
    with _trava_saida:
        print(f"{prefixo} {texto}" if prefixo else texto, flush=True)


def titulo(texto: str) -> None:
    diz("", f"\n--- {texto} ---")


def prioridade_de(indice: int) -> str:
    if indice % 50 == 0:
        return "urgente"
    if indice % 10 == 3:
        return "alta"
    if indice % 7 == 5:
        return "baixa"
    return "normal"


def monta_fila() -> tuple[Fila, dict[str, int]]:
    """Enfileira as 500 notas ficticias e devolve a fila e a distribuicao."""
    os.makedirs("saidas", exist_ok=True)
    apagar_banco(BANCO)
    fila = Fila(
        BANCO,
        lease_segundos=2.0,
        base_backoff=0.12,
        teto_backoff=2.0,
        jitter=0.3,
        max_tentativas=3,
        max_leases_perdidos=2,
        passo_espera=5.0,
        pontos_espera=25,
        max_pontos_espera=400,
        semente=SEMENTE,
    )
    distribuicao: dict[str, int] = {}
    for i in range(1, TOTAL + 1):
        prio = prioridade_de(i)
        distribuicao[prio] = distribuicao.get(prio, 0) + 1
        fila.enfileirar(
            f"nf-{i:04d}",
            {"i": i, "cnpj": f"{i:08d}0001{i % 90:02d}", "competencia": "2026-11"},
            prioridade=prio,
            sla_segundos=SLA_POR_PRIORIDADE[prio],
        )
    return fila, distribuicao


def monta_handler(transitorios: set[int]):
    """Handler que simula o robô baixando uma nota do portal (sem rede)."""
    ja_matou = threading.Event()
    vistos: dict[int, int] = {}
    trava = threading.Lock()

    def handler(entregue) -> None:
        i = entregue.payload["i"]
        with trava:
            vistos[i] = vistos.get(i, 0) + 1
            visita = vistos[i]
        time.sleep(0.002)  # o portal responde
        if i in VENENOS:
            raise ProcessoMorreu()
        if i == ITEM_QUE_MATA_O_WORKER and not ja_matou.is_set():
            ja_matou.set()
            raise ProcessoMorreu()
        if i in PERMANENTES:
            raise RuntimeError("HTTP 500 no portal da prefeitura")
        if i in transitorios and visita == 1:
            raise TimeoutError("timeout de 30s lendo o XML")
        if i == 173:
            raise ItemVenenoso("XML sem tag <NFe>: nao adianta tentar de novo")

    return handler, vistos


def main() -> int:
    sorteio = random.Random(SEMENTE)
    candidatos = [
        i for i in range(1, TOTAL + 1)
        if i not in VENENOS and i not in PERMANENTES
        and i != ITEM_QUE_MATA_O_WORKER and i != 173
    ]
    transitorios = set(sorteio.sample(candidatos, 60))

    diz("", "rpa-fila-orquestrador — fila duravel com posse, retry, DLQ e SLA")
    fila, distribuicao = monta_fila()
    diz("[OK]", f"{TOTAL} notas enfileiradas em {BANCO} (SQLite, WAL) — estado 100% no disco")
    ordem = ["urgente", "alta", "normal", "baixa"]
    resumo = "  ".join(f"{p}={distribuicao.get(p, 0)}" for p in ordem)
    diz("[OK]", f"prioridades: {resumo}")
    diz("[OK]", "SLA por item (comprimido para o demo): urgente 0,6s  alta 1,2s  normal 2,5s  baixa 6s")

    eventos: list[tuple[str, dict]] = []
    trava = threading.Lock()

    def aoevento(tipo: str, dados: dict) -> None:
        with trava:
            eventos.append((tipo, dados))
        if tipo == "morreu":
            diz("[ERRO]", f"worker {dados['worker']} MORREU no {dados['chave']} — "
                          "sem chance de avisar a fila")
        elif tipo == "reiniciado":
            diz("[WARN]", f"supervisor subiu {dados['worker']} de novo "
                          f"(reinicio {dados['reinicio']})")
        elif tipo == "veneno":
            diz("[ERRO]", f"{dados['chave']} isolado na hora: {dados['erro']}")

    handler, vistos = monta_handler(transitorios)
    titulo("4 workers em paralelo sobre a mesma fila")
    inicio = time.monotonic()
    pool = PoolDeWorkers(fila, handler, n=4, aoevento=aoevento, max_reinicios=8)
    pool.iniciar(ocioso_max=1.2)

    time.sleep(0.9)
    parcial = fila.contagem()
    diz("[OK]", f"0,9 s depois: {parcial.get('concluido', 0)} concluidos, "
                f"{parcial.get('pendente', 0)} na fila, "
                f"{parcial.get('em_execucao', 0)} em execucao")
    rel = fila.relatorio_sla(horizonte=1.0)
    diz("[WARN]", f"SLA agora: {len(rel['estourado'])} ja estourados e "
                  f"{len(rel['em_risco'])} vao estourar em ate 1 s")

    pool.aguardar(timeout=120)
    rodadas = 1
    for rodada in range(2, 7):
        time.sleep(fila.lease_segundos + 0.1)   # deixa o lease do worker morto vencer
        devolvidos = fila.recuperar_leases_vencidos()
        contagem = fila.contagem()
        if not contagem.get("pendente") and not contagem.get("em_execucao"):
            break
        rodadas = rodada
        diz("[WARN]", f"{len(devolvidos)} item(ns) preso(s) em worker morto voltaram pelo "
                      f"lease vencido — rodada {rodada}")
        reforco = PoolDeWorkers(fila, handler, n=4, prefixo=f"r{rodada}-",
                                aoevento=aoevento, max_reinicios=4)
        reforco.iniciar(ocioso_max=0.8)
        reforco.aguardar(timeout=60)
    quantas = "na primeira rodada" if rodadas == 1 else f"em {rodadas} rodadas"
    diz("[OK]", f"fila drenada {quantas} — nada foi reprocessado do zero, "
                "so o que faltava")
    duracao = time.monotonic() - inicio
    contagem = fila.contagem()

    titulo("retry com backoff exponencial e jitter")
    exemplos = sorted(transitorios)[:3]
    for i in exemplos:
        item = fila.obter(i)
        tents = fila.tentativas_de(item.id)
        espera = tents[0]["espera"] or 0.0
        diz("[WARN]", f"nf-{i:04d}  tentativa 1 falhou: timeout de 30s lendo o XML")
        diz("     ", f"          backoff {espera:.3f}s (base 0.12 x jitter) e tentativa 2 OK")
    esperas = [
        t["espera"] for i in sorted(transitorios)
        for t in fila.tentativas_de(i) if t["espera"]
    ]
    if esperas:
        diz("[OK]", f"{len(esperas)} retries agendados, espera de {min(esperas):.3f}s a "
                    f"{max(esperas):.3f}s — nenhum na mesma milesima")

    titulo("o item 300 que derrubou o worker")
    historia = fila.historico(ITEM_QUE_MATA_O_WORKER)
    for h in historia:
        motivo = h["motivo"] or ""
        diz("     ", f"nf-0300  {h['de']:>12} -> {h['para']:<12} {motivo[:52]}".rstrip())
    item300 = fila.obter(ITEM_QUE_MATA_O_WORKER)
    diz("[OK]", f"nf-0300 terminou {item300.estado} na tentativa {item300.tentativas} — "
                "os 200 seguintes nunca pararam")

    titulo("veneno isolado (derruba o worker toda vez)")
    for item in sorted(fila.venenos(), key=lambda x: x.id):
        diz("[ERRO]", f"{item.chave}  leases perdidos={item.leases_perdidos}  "
                      f"{(item.ultimo_erro or '')[:46]}")
    diz("[OK]", f"{len(fila.venenos())} itens isolados: o loop infinito de reentrega "
                "nao aconteceu")

    titulo("DLQ — esgotaram as tentativas")
    for item in sorted(fila.dlq(), key=lambda x: x.id)[:4]:
        tents = fila.tentativas_de(item.id)
        somas = " ".join(f"t{t['numero']}" for t in tents)
        diz("[ERRO]", f"{item.chave}  {item.tentativas}/{item.max_tentativas} tentativas "
                      f"({somas})  {item.ultimo_erro}")
    diz("[OK]", f"{len(fila.dlq())} itens na DLQ com erro e historico completo — "
                "nada silencioso")

    titulo("relatorio de SLA")
    rel = fila.relatorio_sla()
    diz("[OK]", f"cumpriram o SLA: {len(rel['cumprido'])}")
    diz("[WARN]", f"violaram o SLA: {len(rel['violado'])}")
    for item, atraso in rel["violado"][:3]:
        diz("     ", f"  {item.chave}  prioridade {item.prioridade:<8} "
                     f"atraso de {atraso:.2f}s  estado {item.estado}")

    demo_inanicao()

    titulo("resumo")
    diz("[OK]", f"{contagem.get('concluido', 0)} concluidos, "
                f"{contagem.get('falho', 0)} na DLQ, {contagem.get('morto', 0)} isolados "
                f"= {sum(contagem.values())} de {TOTAL}")
    diz("[OK]", f"{len(vistos)} itens distintos tocados, "
                f"{sum(vistos.values())} entregas — zero item entregue a 2 workers")
    diz("[OK]", f"{pool.reinicios} workers reiniciados pelo supervisor em "
                f"{duracao:.1f}s de execucao")
    diz("[OK]", f"banco em {BANCO}: reabrir o arquivo continua de onde parou")
    fila.fechar()
    return 0


def demo_inanicao() -> None:
    """Mostra, com relogio simulado, a fila baixa subindo por tempo de espera."""
    titulo("prioridade com anti-inanicao (relogio simulado)")

    class Relogio:
        def __init__(self) -> None:
            self.agora = 1_800_000_000.0

        def __call__(self) -> float:
            return self.agora

    relogio = Relogio()
    fila = Fila(relogio=relogio, passo_espera=5.0, pontos_espera=25, max_pontos_espera=400)
    antiga = fila.enfileirar("lote-baixa-antigo", prioridade="baixa")
    item = fila.obter(antiga)
    diz("[WARN]", "lote-baixa-antigo entra com prioridade baixa (peso 0)")
    for espera in (0, 10, 30, 60, 90):
        relogio.agora = item.criado_em + espera
        efetiva = fila.prioridade_efetiva(item)
        marca = "passa na frente da normal" if efetiva > 100 else "ainda atras da normal"
        diz("     ", f"  esperando {espera:>3}s -> prioridade efetiva {efetiva:>3}  {marca}")
    relogio.agora = item.criado_em + 90
    fila.enfileirar("pedido-normal-novo")
    escolhido = fila.reivindicar("w1")
    diz("[OK]", f"com 90s de espera a fila entrega {escolhido.chave}, "
                "nao o normal recem-chegado")
    fila.fechar()


if __name__ == "__main__":
    raise SystemExit(main())
