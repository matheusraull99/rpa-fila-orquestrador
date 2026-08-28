"""A fila em si: SQLite duravel, entrega com posse, retry, DLQ, veneno e SLA."""

from __future__ import annotations

import dataclasses
import json
import os
import random
import sqlite3
import threading
import time
from typing import Any, Callable, Iterable

from .modelo import Item, ItemEntregue, PRIORIDADES, TRANSICOES, peso

ESQUEMA = """
CREATE TABLE IF NOT EXISTS itens (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    chave           TEXT    NOT NULL UNIQUE,
    payload         TEXT    NOT NULL,
    prioridade      TEXT    NOT NULL,
    peso            INTEGER NOT NULL,
    estado          TEXT    NOT NULL,
    tentativas      INTEGER NOT NULL DEFAULT 0,
    max_tentativas  INTEGER NOT NULL,
    criado_em       REAL    NOT NULL,
    disponivel_em   REAL    NOT NULL,
    prazo_sla       REAL,
    lease_ate       REAL,
    dono            TEXT,
    leases_perdidos INTEGER NOT NULL DEFAULT 0,
    ultimo_erro     TEXT,
    concluido_em    REAL
);
CREATE INDEX IF NOT EXISTS ix_itens_entrega ON itens (estado, disponivel_em);
CREATE INDEX IF NOT EXISTS ix_itens_lease   ON itens (estado, lease_ate);

CREATE TABLE IF NOT EXISTS transicoes (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    item_id  INTEGER NOT NULL,
    de       TEXT    NOT NULL,
    para     TEXT    NOT NULL,
    quando   REAL    NOT NULL,
    dono     TEXT,
    motivo   TEXT
);
CREATE INDEX IF NOT EXISTS ix_transicoes_item ON transicoes (item_id, id);

CREATE TABLE IF NOT EXISTS tentativas (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    item_id  INTEGER NOT NULL,
    numero   INTEGER NOT NULL,
    quando   REAL    NOT NULL,
    dono     TEXT,
    erro     TEXT,
    espera   REAL
);
CREATE INDEX IF NOT EXISTS ix_tentativas_item ON tentativas (item_id, numero);
"""

COLUNAS = (
    "id, chave, payload, prioridade, estado, tentativas, max_tentativas, criado_em, "
    "disponivel_em, prazo_sla, lease_ate, dono, leases_perdidos, ultimo_erro, concluido_em"
)


class TransicaoInvalida(RuntimeError):
    """Tentativa de mover um item para um estado que a maquina nao permite."""


class LeasePerdido(RuntimeError):
    """O worker tentou concluir/falhar um item cuja posse ja nao e mais dele."""


class Fila:
    """Fila de trabalho duravel em SQLite.

    Todo o estado mora no banco: se o processo morrer no meio, basta reabrir o
    mesmo arquivo que a fila continua de onde parou. Nada e mantido so em memoria.

    Parametros de politica:
      ``lease_segundos``      quanto tempo o item fica reservado para um worker;
      ``base_backoff``        primeira espera do retry (dobra a cada tentativa);
      ``teto_backoff``        limite superior da espera;
      ``jitter``              fracao (0..1) de ruido aplicado a espera;
      ``max_leases_perdidos`` quantos leases um item pode perder antes de ser
                              tratado como veneno e isolado.
    Anti-inanicao: ``passo_espera`` segundos de espera valem ``pontos_espera``
    pontos de prioridade, ate o teto ``max_pontos_espera``.
    """

    def __init__(
        self,
        caminho: str = ":memory:",
        *,
        lease_segundos: float = 30.0,
        base_backoff: float = 1.0,
        teto_backoff: float = 60.0,
        jitter: float = 0.25,
        max_tentativas: int = 3,
        max_leases_perdidos: int = 2,
        passo_espera: float = 10.0,
        pontos_espera: int = 25,
        max_pontos_espera: int = 400,
        relogio: Callable[[], float] = time.time,
        semente: int = 20261124,
    ) -> None:
        self.caminho = caminho
        self.lease_segundos = lease_segundos
        self.base_backoff = base_backoff
        self.teto_backoff = teto_backoff
        self.jitter = jitter
        self.max_tentativas = max_tentativas
        self.max_leases_perdidos = max_leases_perdidos
        self.passo_espera = passo_espera
        self.pontos_espera = pontos_espera
        self.max_pontos_espera = max_pontos_espera
        self.relogio = relogio
        self._sorteio = random.Random(semente)
        self._trava_sorteio = threading.Lock()
        self._local = threading.local()
        self._compartilhada: sqlite3.Connection | None = None
        if caminho == ":memory:":
            # Em memoria nao ha arquivo para varias conexoes compartilharem:
            # usa-se uma unica conexao serializada por trava.
            self._compartilhada = self._nova_conexao()
            self._trava_memoria = threading.Lock()
        else:
            self._trava_memoria = None  # type: ignore[assignment]
        with self._conexao() as con:
            con.executescript(ESQUEMA)

    # ------------------------------------------------------------------ infra

    def _nova_conexao(self) -> sqlite3.Connection:
        con = sqlite3.connect(
            self.caminho, timeout=30.0, isolation_level=None, check_same_thread=False
        )
        con.row_factory = sqlite3.Row
        con.execute("PRAGMA busy_timeout=30000")
        if self.caminho != ":memory:":
            con.execute("PRAGMA journal_mode=WAL")
            con.execute("PRAGMA synchronous=NORMAL")
        return con

    def _conexao(self) -> sqlite3.Connection:
        if self._compartilhada is not None:
            return self._compartilhada
        con = getattr(self._local, "con", None)
        if con is None:
            con = self._nova_conexao()
            self._local.con = con
        return con

    class _Escrita:
        """Context manager de transacao exclusiva (BEGIN IMMEDIATE)."""

        def __init__(self, fila: "Fila") -> None:
            self.fila = fila

        def __enter__(self) -> sqlite3.Connection:
            if self.fila._trava_memoria is not None:
                self.fila._trava_memoria.acquire()
            self.con = self.fila._conexao()
            self.con.execute("BEGIN IMMEDIATE")
            return self.con

        def __exit__(self, exc_tipo, exc, tb) -> bool:
            try:
                if exc_tipo is None:
                    self.con.execute("COMMIT")
                else:
                    self.con.execute("ROLLBACK")
            finally:
                if self.fila._trava_memoria is not None:
                    self.fila._trava_memoria.release()
            return False

    def _escrita(self) -> "Fila._Escrita":
        return Fila._Escrita(self)

    def _ler(self, sql: str, args: Iterable[Any] = ()) -> list[sqlite3.Row]:
        if self._trava_memoria is not None:
            with self._trava_memoria:
                return self._conexao().execute(sql, tuple(args)).fetchall()
        return self._conexao().execute(sql, tuple(args)).fetchall()

    def fechar_thread(self) -> None:
        """Fecha so a conexao desta thread. No modo em memoria e um no-op."""
        if self._compartilhada is not None:
            return
        con = getattr(self._local, "con", None)
        if con is not None:
            con.close()
            self._local.con = None

    def fechar(self) -> None:
        """Fecha a fila inteira (usar apenas quando ninguem mais vai escrever)."""
        if self._compartilhada is not None:
            self._compartilhada.close()
            self._compartilhada = None
            return
        self.fechar_thread()

    # ------------------------------------------------------------- transicoes

    @staticmethod
    def _valida(de: str, para: str) -> None:
        if para not in TRANSICOES.get(de, set()):
            raise TransicaoInvalida(f"{de} -> {para} nao e uma transicao valida")

    def _registra(
        self,
        con: sqlite3.Connection,
        item_id: int,
        de: str,
        para: str,
        agora: float,
        dono: str | None = None,
        motivo: str | None = None,
    ) -> None:
        self._valida(de, para)
        con.execute(
            "INSERT INTO transicoes (item_id, de, para, quando, dono, motivo)"
            " VALUES (?,?,?,?,?,?)",
            (item_id, de, para, agora, dono, motivo),
        )

    # ---------------------------------------------------------------- entrada

    def enfileirar(
        self,
        chave: str,
        payload: Any = None,
        *,
        prioridade: str = "normal",
        max_tentativas: int | None = None,
        sla_segundos: float | None = None,
        atraso: float = 0.0,
    ) -> int:
        """Grava um item novo e devolve o id. ``chave`` e unica (idempotencia)."""
        if prioridade not in PRIORIDADES:
            raise ValueError(f"prioridade desconhecida: {prioridade!r}")
        agora = self.relogio()
        with self._escrita() as con:
            cur = con.execute(
                "INSERT INTO itens (chave, payload, prioridade, peso, estado,"
                " max_tentativas, criado_em, disponivel_em, prazo_sla)"
                " VALUES (?,?,?,?,'pendente',?,?,?,?)",
                (
                    chave,
                    json.dumps(payload, ensure_ascii=False),
                    prioridade,
                    peso(prioridade),
                    max_tentativas if max_tentativas is not None else self.max_tentativas,
                    agora,
                    agora + atraso,
                    None if sla_segundos is None else agora + sla_segundos,
                ),
            )
            return int(cur.lastrowid)

    # ---------------------------------------------------------------- entrega

    def _sql_prioridade_efetiva(self) -> str:
        """Prioridade + bonus de espera (anti-inanicao), calculado em SQL."""
        return (
            "(peso + MIN(:teto, CAST((:agora - criado_em) / :passo AS INTEGER) * :pontos))"
        )

    def prioridade_efetiva(self, item: Item, agora: float | None = None) -> int:
        """Mesma conta da entrega, exposta para relatorio e teste."""
        agora = self.relogio() if agora is None else agora
        bonus = int((agora - item.criado_em) // self.passo_espera) * self.pontos_espera
        return peso(item.prioridade) + min(self.max_pontos_espera, bonus)

    def reivindicar(self, dono: str) -> ItemEntregue | None:
        """Entrega UM item ao worker ``dono``, com posse ate ``lease_ate``.

        A selecao e o carimbo da posse acontecem na MESMA transacao exclusiva:
        e isso que garante que dois workers nunca peguem o mesmo item.
        """
        agora = self.relogio()
        self.recuperar_leases_vencidos(agora=agora)
        with self._escrita() as con:
            linha = con.execute(
                f"SELECT {COLUNAS} FROM itens"
                " WHERE estado = 'pendente' AND disponivel_em <= :agora"
                f" ORDER BY {self._sql_prioridade_efetiva()} DESC,"
                " COALESCE(prazo_sla, 9e18) ASC, id ASC LIMIT 1",
                {
                    "agora": agora,
                    "passo": self.passo_espera,
                    "pontos": self.pontos_espera,
                    "teto": self.max_pontos_espera,
                },
            ).fetchone()
            if linha is None:
                return None
            lease_ate = agora + self.lease_segundos
            con.execute(
                "UPDATE itens SET estado='em_execucao', lease_ate=?, dono=?,"
                " tentativas = tentativas + 1 WHERE id=? AND estado='pendente'",
                (lease_ate, dono, linha["id"]),
            )
            self._registra(con, linha["id"], "pendente", "em_execucao", agora, dono)
            con.execute(
                "INSERT INTO tentativas (item_id, numero, quando, dono) VALUES (?,?,?,?)",
                (linha["id"], linha["tentativas"] + 1, agora, dono),
            )
            item = self._para_item(linha)
            item = dataclasses.replace(
                item,
                estado="em_execucao",
                tentativas=item.tentativas + 1,
                lease_ate=lease_ate,
                dono=dono,
            )
        return ItemEntregue(item=item, lease_ate=lease_ate, dono=dono)

    def renovar_lease(self, item_id: int, dono: str) -> float:
        """Estende a posse de um item que ainda esta sendo trabalhado."""
        agora = self.relogio()
        novo = agora + self.lease_segundos
        with self._escrita() as con:
            cur = con.execute(
                "UPDATE itens SET lease_ate=? WHERE id=? AND dono=? AND estado='em_execucao'"
                " AND lease_ate > ?",
                (novo, item_id, dono, agora),
            )
            if cur.rowcount == 0:
                raise LeasePerdido(f"item {item_id} nao esta mais com {dono}")
        return novo

    def recuperar_leases_vencidos(self, agora: float | None = None) -> list[int]:
        """Devolve para a fila (ou isola como veneno) os itens de lease vencido.

        Lease vencido significa uma coisa so: o processo que segurava o item
        sumiu sem dizer nada. Ninguem precisa avisar a fila — o prazo faz isso.
        """
        agora = self.relogio() if agora is None else agora
        devolvidos: list[int] = []
        with self._escrita() as con:
            linhas = con.execute(
                f"SELECT {COLUNAS} FROM itens WHERE estado='em_execucao' AND lease_ate <= ?",
                (agora,),
            ).fetchall()
            for linha in linhas:
                perdidos = linha["leases_perdidos"] + 1
                motivo = f"lease vencido (dono {linha['dono']}), perda {perdidos}"
                if perdidos >= self.max_leases_perdidos:
                    con.execute(
                        "UPDATE itens SET estado='morto', lease_ate=NULL, dono=NULL,"
                        " leases_perdidos=?, ultimo_erro=?, concluido_em=? WHERE id=?",
                        (perdidos, "veneno: " + motivo, agora, linha["id"]),
                    )
                    self._registra(
                        con, linha["id"], "em_execucao", "morto", agora,
                        linha["dono"], "veneno: derrubou o worker " + str(perdidos) + "x",
                    )
                else:
                    con.execute(
                        "UPDATE itens SET estado='pendente', lease_ate=NULL, dono=NULL,"
                        " leases_perdidos=?, disponivel_em=?, ultimo_erro=? WHERE id=?",
                        (perdidos, agora, motivo, linha["id"]),
                    )
                    self._registra(
                        con, linha["id"], "em_execucao", "pendente", agora,
                        linha["dono"], motivo,
                    )
                devolvidos.append(int(linha["id"]))
        return devolvidos

    # ----------------------------------------------------------------- saidas

    def concluir(self, item_id: int, dono: str) -> None:
        """Marca o item como concluido. So o dono do lease vigente consegue."""
        agora = self.relogio()
        with self._escrita() as con:
            cur = con.execute(
                "UPDATE itens SET estado='concluido', concluido_em=?, lease_ate=NULL,"
                " dono=NULL, ultimo_erro=NULL WHERE id=? AND dono=? AND estado='em_execucao'",
                (agora, item_id, dono),
            )
            if cur.rowcount == 0:
                raise LeasePerdido(f"item {item_id} nao esta mais com {dono}")
            self._registra(con, item_id, "em_execucao", "concluido", agora, dono)

    def espera_do_backoff(self, tentativa: int) -> float:
        """Backoff exponencial com teto e jitter. ``tentativa`` comeca em 1."""
        bruto = min(self.teto_backoff, self.base_backoff * (2 ** max(0, tentativa - 1)))
        with self._trava_sorteio:
            ruido = self._sorteio.uniform(-self.jitter, self.jitter)
        return max(0.0, bruto * (1.0 + ruido))

    def falhar(self, item_id: int, dono: str, erro: str) -> str:
        """Registra a falha da tentativa. Devolve o estado resultante.

        Se ainda ha tentativa sobrando, volta para ``pendente`` com o instante de
        reentrega adiado pelo backoff. Se estourou, vai para ``falho`` (DLQ) com
        o ultimo erro e o historico completo de tentativas preservado.
        """
        agora = self.relogio()
        with self._escrita() as con:
            linha = con.execute(
                f"SELECT {COLUNAS} FROM itens WHERE id=?", (item_id,)
            ).fetchone()
            if linha is None or linha["dono"] != dono or linha["estado"] != "em_execucao":
                raise LeasePerdido(f"item {item_id} nao esta mais com {dono}")
            tentativas = linha["tentativas"]
            if tentativas >= linha["max_tentativas"]:
                con.execute(
                    "UPDATE itens SET estado='falho', ultimo_erro=?, lease_ate=NULL,"
                    " dono=NULL, concluido_em=? WHERE id=?",
                    (erro, agora, item_id),
                )
                self._registra(con, item_id, "em_execucao", "falho", agora, dono, erro)
                estado = "falho"
                espera = 0.0
            else:
                espera = self.espera_do_backoff(tentativas)
                con.execute(
                    "UPDATE itens SET estado='pendente', ultimo_erro=?, lease_ate=NULL,"
                    " dono=NULL, disponivel_em=? WHERE id=?",
                    (erro, agora + espera, item_id),
                )
                self._registra(con, item_id, "em_execucao", "pendente", agora, dono, erro)
                estado = "pendente"
            con.execute(
                "UPDATE tentativas SET erro=?, espera=? WHERE item_id=? AND numero=?",
                (erro, espera, item_id, tentativas),
            )
        return estado

    def envenenar(self, item_id: int, dono: str, motivo: str) -> None:
        """Isola o item na hora: ele derruba o worker, nao adianta reentregar."""
        agora = self.relogio()
        with self._escrita() as con:
            cur = con.execute(
                "UPDATE itens SET estado='morto', ultimo_erro=?, lease_ate=NULL,"
                " dono=NULL, concluido_em=? WHERE id=? AND dono=? AND estado='em_execucao'",
                ("veneno: " + motivo, agora, item_id, dono),
            )
            if cur.rowcount == 0:
                raise LeasePerdido(f"item {item_id} nao esta mais com {dono}")
            self._registra(con, item_id, "em_execucao", "morto", agora, dono, motivo)

    def reprocessar(self, item_id: int, *, tentativas_extras: int = 1) -> None:
        """Tira um item da DLQ (ou do isolamento) e devolve para a fila."""
        agora = self.relogio()
        with self._escrita() as con:
            linha = con.execute(
                "SELECT estado, max_tentativas FROM itens WHERE id=?", (item_id,)
            ).fetchone()
            if linha is None:
                raise KeyError(item_id)
            con.execute(
                "UPDATE itens SET estado='pendente', disponivel_em=?, concluido_em=NULL,"
                " leases_perdidos=0, max_tentativas=? WHERE id=?",
                (agora, linha["max_tentativas"] + tentativas_extras, item_id),
            )
            self._registra(
                con, item_id, linha["estado"], "pendente", agora, None, "reprocessamento"
            )

    # -------------------------------------------------------------- consultas

    @staticmethod
    def _para_item(linha: sqlite3.Row) -> Item:
        return Item(
            id=int(linha["id"]),
            chave=linha["chave"],
            payload=json.loads(linha["payload"]),
            prioridade=linha["prioridade"],
            estado=linha["estado"],
            tentativas=int(linha["tentativas"]),
            max_tentativas=int(linha["max_tentativas"]),
            criado_em=float(linha["criado_em"]),
            disponivel_em=float(linha["disponivel_em"]),
            prazo_sla=linha["prazo_sla"],
            lease_ate=linha["lease_ate"],
            dono=linha["dono"],
            leases_perdidos=int(linha["leases_perdidos"]),
            ultimo_erro=linha["ultimo_erro"],
            concluido_em=linha["concluido_em"],
        )

    def obter(self, item_id: int) -> Item:
        linhas = self._ler(f"SELECT {COLUNAS} FROM itens WHERE id=?", (item_id,))
        if not linhas:
            raise KeyError(item_id)
        return self._para_item(linhas[0])

    def contagem(self) -> dict[str, int]:
        """Quantos itens em cada estado."""
        linhas = self._ler("SELECT estado, COUNT(*) c FROM itens GROUP BY estado")
        return {linha["estado"]: int(linha["c"]) for linha in linhas}

    def dlq(self) -> list[Item]:
        """Itens que esgotaram as tentativas, mais recentes primeiro."""
        linhas = self._ler(
            f"SELECT {COLUNAS} FROM itens WHERE estado='falho' ORDER BY concluido_em DESC"
        )
        return [self._para_item(linha) for linha in linhas]

    def venenos(self) -> list[Item]:
        """Itens isolados por derrubarem o worker."""
        linhas = self._ler(
            f"SELECT {COLUNAS} FROM itens WHERE estado='morto' ORDER BY concluido_em DESC"
        )
        return [self._para_item(linha) for linha in linhas]

    def historico(self, item_id: int) -> list[dict[str, Any]]:
        """Transicoes registradas do item, em ordem."""
        linhas = self._ler(
            "SELECT de, para, quando, dono, motivo FROM transicoes"
            " WHERE item_id=? ORDER BY id",
            (item_id,),
        )
        return [dict(linha) for linha in linhas]

    def tentativas_de(self, item_id: int) -> list[dict[str, Any]]:
        """Historico de tentativas do item: quando, quem, erro e espera aplicada."""
        linhas = self._ler(
            "SELECT numero, quando, dono, erro, espera FROM tentativas"
            " WHERE item_id=? ORDER BY numero",
            (item_id,),
        )
        return [dict(linha) for linha in linhas]

    # ------------------------------------------------------------------- SLA

    def relatorio_sla(self, agora: float | None = None, horizonte: float = 60.0) -> dict:
        """Divide os itens com SLA em: estourado, em risco, no prazo, cumprido.

        ``estourado``  passou do prazo e ainda nao terminou;
        ``em_risco``   ainda no prazo, mas vence dentro do ``horizonte``;
        ``violado``    terminou depois do prazo (o estrago ja aconteceu).
        """
        agora = self.relogio() if agora is None else agora
        linhas = self._ler(f"SELECT {COLUNAS} FROM itens WHERE prazo_sla IS NOT NULL")
        rel = {
            "estourado": [], "em_risco": [], "no_prazo": [],
            "cumprido": [], "violado": [],
        }
        for linha in linhas:
            item = self._para_item(linha)
            prazo = float(item.prazo_sla or 0.0)
            if item.terminal:
                fim = float(item.concluido_em or agora)
                rel["violado" if fim > prazo else "cumprido"].append((item, fim - prazo))
            elif agora > prazo:
                rel["estourado"].append((item, agora - prazo))
            elif prazo - agora <= horizonte:
                rel["em_risco"].append((item, prazo - agora))
            else:
                rel["no_prazo"].append((item, prazo - agora))
        for chave in rel:
            reverso = chave in ("estourado", "violado")
            rel[chave].sort(key=lambda par: par[1], reverse=reverso)
        return rel

    def pendentes_por_prioridade(self) -> dict[str, int]:
        linhas = self._ler(
            "SELECT prioridade, COUNT(*) c FROM itens WHERE estado='pendente'"
            " GROUP BY prioridade"
        )
        return {linha["prioridade"]: int(linha["c"]) for linha in linhas}


def apagar_banco(caminho: str) -> None:
    """Remove o arquivo do banco e os companheiros do WAL, se existirem."""
    for sufixo in ("", "-wal", "-shm"):
        alvo = caminho + sufixo
        if os.path.exists(alvo):
            os.remove(alvo)
