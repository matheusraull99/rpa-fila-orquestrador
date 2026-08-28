"""Testes com threads de verdade: nenhum item pode ser processado duas vezes."""

import collections
import threading
import time
import unittest

from apoio import PastaTemporaria

from fila import Fila
from fila.worker import ItemVenenoso, PoolDeWorkers, ProcessoMorreu, Worker


class TesteExclusividade(unittest.TestCase):
    """A garantia central da fila: entrega exclusiva sob concorrencia real."""

    def setUp(self):
        self.pasta = PastaTemporaria()
        self.addCleanup(self.pasta.limpar)

    def _fila(self, **kw):
        fila = Fila(self.pasta.caminho(), **kw)
        self.addCleanup(fila.fechar)
        return fila

    def test_500_itens_e_8_workers_sem_processar_duas_vezes(self):
        fila = self._fila(lease_segundos=30.0)
        total = 500
        for i in range(total):
            fila.enfileirar(f"nf-{i:04d}", {"i": i})

        vistos = []
        trava = threading.Lock()

        def handler(entregue):
            with trava:
                vistos.append(entregue.id)

        pool = PoolDeWorkers(fila, handler, n=8)
        pool.iniciar(ocioso_max=0.4)
        pool.aguardar(timeout=90)

        contagem = collections.Counter(vistos)
        duplicados = {k: v for k, v in contagem.items() if v > 1}
        self.assertEqual(duplicados, {}, f"itens entregues mais de uma vez: {duplicados}")
        self.assertEqual(len(vistos), total)
        self.assertEqual(fila.contagem(), {"concluido": total})
        self.assertGreaterEqual(
            sum(1 for w in pool.workers if w.processados > 0), 2,
            "o teste precisa de trabalho distribuido para valer alguma coisa",
        )

    def test_reivindicar_direto_de_12_threads_nao_duplica(self):
        """Sem worker no meio: 12 threads brigando pelo mesmo `reivindicar`."""
        fila = self._fila(lease_segundos=60.0)
        total = 300
        for i in range(total):
            fila.enfileirar(f"item-{i:04d}")

        colhidos: list[int] = []
        trava = threading.Lock()
        largada = threading.Event()

        def puxar(nome):
            largada.wait()
            meus = []
            while True:
                entregue = fila.reivindicar(nome)
                if entregue is None:
                    break
                meus.append(entregue.id)
            with trava:
                colhidos.extend(meus)
            fila.fechar_thread()

        threads = [threading.Thread(target=puxar, args=(f"t{i}",)) for i in range(12)]
        for t in threads:
            t.start()
        largada.set()
        for t in threads:
            t.join(60)

        self.assertEqual(len(colhidos), total)
        self.assertEqual(len(set(colhidos)), total, "dois workers pegaram o mesmo item")

    def test_estado_final_bate_com_o_enfileirado(self):
        """Nenhum item some: concluido + falho + morto = total enfileirado."""
        fila = self._fila(lease_segundos=30.0, base_backoff=0.01, max_tentativas=2)
        total = 200
        for i in range(total):
            fila.enfileirar(f"nf-{i:04d}", {"i": i})

        def handler(entregue):
            i = entregue.payload["i"]
            if i % 25 == 0:
                raise RuntimeError("HTTP 500 no portal")
            if i % 37 == 0:
                raise ItemVenenoso("payload corrompido")

        pool = PoolDeWorkers(fila, handler, n=6)
        pool.iniciar(ocioso_max=0.5)
        pool.aguardar(timeout=90)

        contagem = fila.contagem()
        self.assertEqual(sum(contagem.values()), total)
        self.assertNotIn("pendente", contagem)
        self.assertNotIn("em_execucao", contagem)
        self.assertEqual(contagem["falho"], 8)      # 0, 25, 50, ..., 175
        self.assertEqual(contagem["morto"], 5)      # 37, 74, 111, 148, 185


class TesteWorkerQueMorre(unittest.TestCase):
    def setUp(self):
        self.pasta = PastaTemporaria()
        self.addCleanup(self.pasta.limpar)

    def test_worker_morto_no_meio_devolve_o_item_pelo_lease(self):
        fila = Fila(self.pasta.caminho(), lease_segundos=0.3, max_leases_perdidos=5)
        self.addCleanup(fila.fechar)
        for i in range(6):
            fila.enfileirar(f"nf-{i}", {"i": i})

        def suicida(entregue):
            raise ProcessoMorreu()

        assassino = Worker("morrinha", fila, suicida)
        with self.assertRaises(ProcessoMorreu):
            assassino.passo()
        preso = fila.obter(1)
        self.assertEqual(preso.estado, "em_execucao")
        self.assertEqual(preso.dono, "morrinha")

        time.sleep(0.4)  # o lease vence sozinho, ninguem precisa avisar a fila

        processados = []
        sobrevivente = Worker("firme", fila, lambda e: processados.append(e.id))
        parar = threading.Event()
        sobrevivente.rodar(parar, ocioso_max=0.2)

        self.assertIn(1, processados, "o item do worker morto nao voltou")
        self.assertEqual(fila.contagem(), {"concluido": 6})
        self.assertEqual(fila.obter(1).leases_perdidos, 1)

    def test_veneno_isolado_nao_derruba_o_pool_em_loop(self):
        """Item que mata o worker toda vez: sem isolamento, o pool nunca termina."""
        fila = Fila(self.pasta.caminho(), lease_segundos=0.2, max_leases_perdidos=3)
        self.addCleanup(fila.fechar)
        fila.enfileirar("veneno", {"mata": True}, prioridade="urgente")
        for i in range(20):
            fila.enfileirar(f"boa-{i:02d}", {"mata": False})

        def handler(entregue):
            if entregue.payload["mata"]:
                raise ProcessoMorreu()

        mortes = 0
        limite = time.monotonic() + 20
        while time.monotonic() < limite:
            pool = PoolDeWorkers(fila, handler, n=3)
            pool.iniciar(ocioso_max=0.3)
            pool.aguardar(timeout=15)
            mortes += sum(w.mortes for w in pool.workers)
            time.sleep(0.25)
            fila.recuperar_leases_vencidos()
            contagem = fila.contagem()
            if not contagem.get("pendente") and not contagem.get("em_execucao"):
                break

        contagem = fila.contagem()
        self.assertEqual(contagem.get("morto"), 1, "o veneno nao foi isolado")
        self.assertEqual(contagem.get("concluido"), 20)
        self.assertLessEqual(mortes, 3, "o veneno derrubou worker mais vezes que o limite")
        self.assertEqual(fila.venenos()[0].chave, "veneno")


if __name__ == "__main__":
    unittest.main()
