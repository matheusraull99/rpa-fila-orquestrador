"""Workers: o laco reivindicar -> processar -> concluir/falhar, e o pool de threads."""

from __future__ import annotations

import threading
import time
from typing import Any, Callable

from .fila import Fila, LeasePerdido
from .modelo import ItemEntregue


class ItemVenenoso(Exception):
    """Erro que o handler levanta quando o item nunca vai passar (isola na hora)."""


class ProcessoMorreu(BaseException):
    """Simula o processo do worker morrendo no meio do item.

    Herda de ``BaseException`` de proposito: nao e um erro de negocio, e a
    ausencia de qualquer aviso. O worker abandona o item SEM chamar ``falhar``,
    exatamente como uma maquina que reinicia. Quem devolve o item e o lease.
    """


class Worker:
    """Um consumidor da fila. Roda em thread propria dentro do pool."""

    def __init__(
        self,
        nome: str,
        fila: Fila,
        handler: Callable[[ItemEntregue], Any],
        *,
        pausa_vazio: float = 0.01,
        aoevento: Callable[[str, dict], None] | None = None,
    ) -> None:
        self.nome = nome
        self.fila = fila
        self.handler = handler
        self.pausa_vazio = pausa_vazio
        self.aoevento = aoevento or (lambda tipo, dados: None)
        self.processados = 0
        self.falhas = 0
        self.mortes = 0
        self.vivo = True

    def _emite(self, tipo: str, **dados: Any) -> None:
        dados["worker"] = self.nome
        self.aoevento(tipo, dados)

    def passo(self) -> bool:
        """Processa no maximo um item. Devolve False se a fila estava vazia."""
        entregue = self.fila.reivindicar(self.nome)
        if entregue is None:
            return False
        self._emite("entregue", item=entregue.id, chave=entregue.chave,
                    tentativa=entregue.item.tentativas)
        try:
            self.handler(entregue)
        except ProcessoMorreu:
            # Abandona sem avisar a fila: o lease e quem vai devolver o item.
            self.mortes += 1
            self.vivo = False
            self._emite("morreu", item=entregue.id, chave=entregue.chave)
            raise
        except ItemVenenoso as exc:
            self.fila.envenenar(entregue.id, self.nome, str(exc))
            self._emite("veneno", item=entregue.id, chave=entregue.chave, erro=str(exc))
            return True
        except Exception as exc:  # erro de negocio: retry com backoff
            self.falhas += 1
            try:
                estado = self.fila.falhar(entregue.id, self.nome, f"{type(exc).__name__}: {exc}")
            except LeasePerdido:
                self._emite("lease_perdido", item=entregue.id, chave=entregue.chave)
                return True
            self._emite("falhou", item=entregue.id, chave=entregue.chave,
                        tentativa=entregue.item.tentativas, erro=str(exc), estado=estado)
            return True
        try:
            self.fila.concluir(entregue.id, self.nome)
        except LeasePerdido:
            self._emite("lease_perdido", item=entregue.id, chave=entregue.chave)
            return True
        self.processados += 1
        self._emite("concluido", item=entregue.id, chave=entregue.chave,
                    tentativa=entregue.item.tentativas)
        return True

    def rodar(self, parar: threading.Event, ocioso_max: float = 0.5) -> None:
        """Consome a fila ate ``parar`` ou ate ficar ocioso por ``ocioso_max``."""
        ocioso_desde: float | None = None
        try:
            while not parar.is_set():
                if self.passo():
                    ocioso_desde = None
                    continue
                agora = time.monotonic()
                if ocioso_desde is None:
                    ocioso_desde = agora
                elif agora - ocioso_desde >= ocioso_max:
                    return
                time.sleep(self.pausa_vazio)
        except ProcessoMorreu:
            return  # a thread termina; o item volta quando o lease vencer
        finally:
            self.fila.fechar_thread()


class PoolDeWorkers:
    """Roda N workers em threads sobre a MESMA fila, sem duplicar item."""

    def __init__(
        self,
        fila: Fila,
        handler: Callable[[ItemEntregue], Any],
        *,
        n: int = 4,
        prefixo: str = "w",
        aoevento: Callable[[str, dict], None] | None = None,
        pausa_vazio: float = 0.01,
        max_reinicios: int = 0,
    ) -> None:
        self.fila = fila
        self.parar = threading.Event()
        self.aoevento = aoevento or (lambda tipo, dados: None)
        self.max_reinicios = max_reinicios
        self.reinicios = 0
        self._trava = threading.Lock()
        self.workers = [
            Worker(f"{prefixo}{i + 1}", fila, handler,
                   aoevento=aoevento, pausa_vazio=pausa_vazio)
            for i in range(n)
        ]
        self._threads: list[threading.Thread] = []

    def _supervisiona(self, w: Worker, ocioso_max: float) -> None:
        """Roda o worker e, se ele MORRER, sobe um substituto — como um servico."""
        while not self.parar.is_set():
            w.vivo = True
            w.rodar(self.parar, ocioso_max)
            if w.vivo:
                return  # saiu por fila vazia, nao por morte
            with self._trava:
                if self.reinicios >= self.max_reinicios:
                    return
                self.reinicios += 1
                numero = self.reinicios
            self.aoevento("reiniciado", {"worker": w.nome, "reinicio": numero})

    def iniciar(self, ocioso_max: float = 0.5) -> None:
        for w in self.workers:
            t = threading.Thread(target=self._supervisiona, args=(w, ocioso_max),
                                 name=w.nome, daemon=True)
            t.start()
            self._threads.append(t)

    def aguardar(self, timeout: float = 60.0) -> None:
        limite = time.monotonic() + timeout
        for t in self._threads:
            t.join(max(0.0, limite - time.monotonic()))
        self.parar.set()

    @property
    def processados(self) -> int:
        return sum(w.processados for w in self.workers)

    @property
    def falhas(self) -> int:
        return sum(w.falhas for w in self.workers)
