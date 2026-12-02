"""
Configuração do A5 em produção (config/a5/, 02/12/2026), que vai na
imagem do S3: o ROUTING routing-a5-1 (o mesmo do registro do A5) e as
permissões com operador, supervisor e administrador.

Carrega os arquivos com o mesmo código do S3 e confere o que o A5
descreveu. Também confere o usuário que a verificação no broker usa.
"""

import importlib.util
import json
import unittest
from pathlib import Path

from s3.permissoes import PoliticaPermissoes
from s3.routing import RoteadorAlertas
from s3.service import AlertService

from fabricas import evento

RAIZ = Path(__file__).resolve().parents[2]
PASTA = RAIZ / "config" / "a5"


def ler(nome: str) -> dict:
    return json.loads((PASTA / nome).read_text(encoding="utf-8"))


def carregar_verificador():
    caminho = RAIZ / "tools" / "verificar_broker.py"
    spec = importlib.util.spec_from_file_location("verificar_broker", caminho)
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


class TestPermissoesA5(unittest.TestCase):

    def setUp(self):
        self.politica = PoliticaPermissoes.de_artefato(ler("permissoes-a5.json"))

    def test_quem_pode_o_que(self):
        """Reconhecer e silenciar: os três; encerrar: supervisor e administrador."""

        esperado = {
            "user:operador": {"ACKNOWLEDGE": True, "MUTE": True, "CLOSE": False},
            "user:supervisor": {"ACKNOWLEDGE": True, "MUTE": True, "CLOSE": True},
            "user:administrador": {"ACKNOWLEDGE": True, "MUTE": True, "CLOSE": True},
            "user:maria": {"ACKNOWLEDGE": False, "MUTE": False, "CLOSE": False},
        }

        for actor, acoes in esperado.items():
            for acao, pode in acoes.items():
                with self.subTest(actor=actor, acao=acao):
                    self.assertEqual(self.politica.permite(actor, acao), pode)


class TestRoutingA5(unittest.TestCase):

    def setUp(self):
        roteador = RoteadorAlertas.de_artefato(ler("routing-a5-1.json"), "routing-a5-1")
        self.service = AlertService(roteador=roteador)

    def test_capacete_vira_alerta_high_com_captura(self):
        alerta = self.service.processar_evento_roteado(
            evento(equipamento="capacete", zona_id="galpao-solda", duracao_ms=8000)
        )

        self.assertEqual(alerta.severidade, "HIGH")
        self.assertEqual(alerta.destinatarios, ["role:supervisor", "role:operador"])
        self.assertEqual(alerta.canais, ["SOUND", "SCREEN", "PUSH"])
        self.assertEqual(alerta.titulo, "EPI ausente: capacete")
        self.assertEqual(alerta.mensagem, "Pessoa sem capacete em galpao-solda há 8 s")
        self.assertTrue(alerta.captura)
        self.assertEqual(alerta.versao_roteamento, "routing-a5-1")

    def test_uncertain_nao_gera_alerta(self):
        """min_status CONFIRMED: evento UNCERTAIN não vira alerta."""

        self.assertIsNone(
            self.service.processar_evento_roteado(evento(status="UNCERTAIN"))
        )


class TestUsuarioDaVerificacao(unittest.TestCase):
    """verificar_broker.py reconhece e encerra com um usuário que pode as duas."""

    @classmethod
    def setUpClass(cls):
        cls.verificador = carregar_verificador()

    def test_com_as_permissoes_do_a5_usa_o_supervisor(self):
        self.assertEqual(
            self.verificador.escolher_actor(ler("permissoes-a5.json")),
            "user:supervisor",
        )

    def test_com_as_de_exemplo_usa_a_maria(self):
        exemplo = json.loads(
            (RAIZ / "contratos" / "Aplicações" / "Permissões de ação (exemplo).json")
            .read_text(encoding="utf-8")
        )
        self.assertEqual(self.verificador.escolher_actor(exemplo), "user:maria")

    def test_sem_arquivo_usa_a_maria(self):
        self.assertEqual(self.verificador.escolher_actor(None), "user:maria")
        self.assertIsNone(self.verificador.ler_permissoes(str(PASTA / "nao-existe.json")))

    def test_usuario_direto_em_actions(self):
        permissoes = {
            "members": {},
            "actions": {"ACKNOWLEDGE": ["user:ana"], "CLOSE": ["user:ana"]},
        }
        self.assertEqual(self.verificador.escolher_actor(permissoes), "user:ana")
