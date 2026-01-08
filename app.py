import os
import time
import json
import logging
from datetime import datetime

import psycopg2
import psycopg2.extras
import requests

logging.basicConfig(level=os.getenv("NIVEL_LOG", "INFO"))

BD_DSN = os.getenv("BD_DSN")
WHATSAPP_URL = os.getenv("WHATSAPP_URL")
WHATSAPP_TOKEN = os.getenv("WHATSAPP_TOKEN")
INTERVALO_SEGUNDOS = int(os.getenv("INTERVALO_SEGUNDOS", "60"))
LIMITE_LOTE = int(os.getenv("LIMITE_LOTE", "50"))
TEMPO_ESPERA_HTTP = int(os.getenv("TEMPO_ESPERA_HTTP", "30"))


def conexao_bd():
    if not BD_DSN:
        raise RuntimeError("Variavel BD_DSN nao definida")
    return psycopg2.connect(BD_DSN)


def buscar_agendamentos_pendentes(limite):
    sql = """
        SELECT
            a.id AS id_agendamento,
            a.whatsapp_paciente AS whatsapp_paciente,
            a.id_tipo_exame AS id_tipo_exame
        FROM agendamentos a
        WHERE a.status = 'confirmado'
          AND a.enviado_em IS NULL
        ORDER BY a.data_hora ASC
        LIMIT %s
    """
    with conexao_bd() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, (limite,))
        return list(cur.fetchall())


def buscar_video_por_tipo(id_tipo_exame):
    sql = """
        SELECT
            v.id AS id_video,
            v.url_video AS url_video
        FROM videos v
        WHERE v.id_tipo_exame = %s
          AND v.ativo = TRUE
        ORDER BY v.id DESC
        LIMIT 1
    """
    with conexao_bd() as c, c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, (id_tipo_exame,))
        return cur.fetchone()


def ja_enviado(id_agendamento):
    sql = """
        SELECT 1
        FROM log_mensagens
        WHERE id_agendamento = %s
          AND status = 'enviado'
        LIMIT 1
    """
    with conexao_bd() as c, c.cursor() as cur:
        cur.execute(sql, (id_agendamento,))
        return cur.fetchone() is not None


def registrar_log(id_agendamento, whatsapp_paciente, id_video, status, id_mensagem_provedor=None, erro=None):
    sql = """
        INSERT INTO log_mensagens
            (id_agendamento, whatsapp_paciente, id_video, id_mensagem_provedor, status, erro, criado_em)
        VALUES
            (%s, %s, %s, %s, %s, %s, NOW())
    """
    with conexao_bd() as c, c.cursor() as cur:
        cur.execute(sql, (id_agendamento, whatsapp_paciente, id_video, id_mensagem_provedor, status, erro))


def marcar_enviado(id_agendamento):
    sql = "UPDATE agendamentos SET enviado_em = NOW() WHERE id = %s"
    with conexao_bd() as c, c.cursor() as cur:
        cur.execute(sql, (id_agendamento,))


def enviar_video_whatsapp(whatsapp_paciente, url_video):
    if not WHATSAPP_URL:
        raise RuntimeError("Variavel WHATSAPP_URL nao definida")
    if not WHATSAPP_TOKEN:
        raise RuntimeError("Variavel WHATSAPP_TOKEN nao definida")

    cabecalhos = {
        "Authorization": f"Bearer {WHATSAPP_TOKEN}",
        "Content-Type": "application/json",
    }
    corpo = {
        "numero": whatsapp_paciente,
        "video_url": url_video,
    }

    r = requests.post(
        WHATSAPP_URL,
        headers=cabecalhos,
        data=json.dumps(corpo),
        timeout=TEMPO_ESPERA_HTTP,
    )
    r.raise_for_status()

    try:
        dados = r.json()
    except Exception:
        return datetime.utcnow().strftime("%Y%m%d%H%M%S%f")

    if isinstance(dados, dict):
        for chave in ("id", "id_mensagem", "mensagem_id", "message_id"):
            if chave in dados and dados[chave]:
                return str(dados[chave])

    return datetime.utcnow().strftime("%Y%m%d%H%M%S%f")


def processar_lote():
    pendentes = buscar_agendamentos_pendentes(LIMITE_LOTE)
    if not pendentes:
        logging.info("Nada pendente")
        return

    for a in pendentes:
        id_agendamento = a["id_agendamento"]
        whatsapp_paciente = a["whatsapp_paciente"]
        id_tipo_exame = a["id_tipo_exame"]

        if ja_enviado(id_agendamento):
            marcar_enviado(id_agendamento)
            continue

        video = buscar_video_por_tipo(id_tipo_exame)
        if not video:
            registrar_log(id_agendamento, whatsapp_paciente, 0, "falhou", erro="sem_video_para_tipo_exame")
            logging.warning(f"Sem video para id_tipo_exame={id_tipo_exame} id_agendamento={id_agendamento}")
            continue

        id_video = video["id_video"]
        url_video = video["url_video"]

        try:
            id_provedor = enviar_video_whatsapp(whatsapp_paciente, url_video)
            registrar_log(id_agendamento, whatsapp_paciente, id_video, "enviado", id_mensagem_provedor=id_provedor)
            marcar_enviado(id_agendamento)
            logging.info(f"Enviado id_agendamento={id_agendamento} para={whatsapp_paciente} id_video={id_video}")
        except Exception as e:
            erro = str(e)[:800]
            registrar_log(id_agendamento, whatsapp_paciente, id_video, "falhou", erro=erro)
            logging.error(f"Falha id_agendamento={id_agendamento}: {erro}")


def principal():
    while True:
        try:
            processar_lote()
        except Exception as e:
            logging.error(f"Erro geral: {str(e)[:800]}")
        time.sleep(INTERVALO_SEGUNDOS)


if __name__ == "__main__":
    principal()
