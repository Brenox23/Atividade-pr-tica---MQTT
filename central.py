"""Central: assinante MQTT + servidor web que alimenta o dashboard."""
import json
import threading

import paho.mqtt.client as mqtt
from flask import Flask, jsonify, render_template

BROKER = "test.mosquitto.org"
PORTA = 1883
# Deve ser IGUAL ao TOPICO_BASE do sensores.py
TOPICO_BASE = "ads/aula05/seunome/sensores"

MAX_HISTORICO = 30
ultimos = {}      # sensor -> última leitura
historico = {}    # sensor -> lista das últimas leituras
trava = threading.Lock()

app = Flask(__name__)


def on_connect(client, userdata, flags, reason_code, properties):
    print(f"[MQTT] conectado ({reason_code}). Assinando {TOPICO_BASE}/#")
    client.subscribe(f"{TOPICO_BASE}/#")


def on_message(client, userdata, msg):
    try:
        dados = json.loads(msg.payload.decode())
    except json.JSONDecodeError:
        print(f"[MQTT] mensagem inválida em {msg.topic}")
        return
    nome = dados["sensor"]
    with trava:
        ultimos[nome] = dados
        lista = historico.setdefault(nome, [])
        lista.append({"t": dados["timestamp"], "v": dados["valor"]})
        del lista[:-MAX_HISTORICO]
    print(f"[MQTT] {nome}: {dados['valor']} {dados['unidade']}")


@app.route("/")
def index():
    return render_template("index.html")


@app.route("/dados")
def dados():
    with trava:
        return jsonify({"ultimos": ultimos, "historico": historico})


if __name__ == "__main__":
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(BROKER, PORTA, 60)
    client.loop_start()
    app.run(host="127.0.0.1", port=5000)
