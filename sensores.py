"""Sensores virtuais: publicam no broker MQTT e enviam ao ThingSpeak."""
import json
import os
import random
import time

import paho.mqtt.client as mqtt
import requests

BROKER = "test.mosquitto.org"
PORTA = 1883
# Troque "seunome" por algo único, pois o broker é público e compartilhado
TOPICO_BASE = "ads/aula05/seunome/sensores"

# Chave de escrita do canal ThingSpeak (Channel > API Keys > Write API Key)
THINGSPEAK_KEY = os.getenv("THINGSPEAK_KEY", "COLE_SUA_WRITE_API_KEY_AQUI")
THINGSPEAK_URL = "https://api.thingspeak.com/update"
INTERVALO_THINGSPEAK = 20  # plano gratuito aceita 1 envio a cada 15 s

# nome -> (mínimo, máximo, unidade, field do ThingSpeak)
SENSORES = {
    "temperatura": (18.0, 35.0, "°C", 1),
    "umidade": (30.0, 90.0, "%", 2),
    "pressao": (990.0, 1030.0, "hPa", 3),
    "umidade_solo": (10.0, 80.0, "%", 4),
    "co2": (400.0, 1200.0, "ppm", 5),
}


def ler_sensores():
    return {
        nome: round(random.uniform(minimo, maximo), 2)
        for nome, (minimo, maximo, _, _) in SENSORES.items()
    }


def enviar_thingspeak(leituras):
    params = {"api_key": THINGSPEAK_KEY}
    for nome, valor in leituras.items():
        params[f"field{SENSORES[nome][3]}"] = valor
    try:
        r = requests.get(THINGSPEAK_URL, params=params, timeout=10)
        # ThingSpeak responde com o ID da entrada; "0" significa falha
        print(f"[ThingSpeak] resposta: {r.text} (entrada 0 = falhou)")
    except requests.RequestException as e:
        print(f"[ThingSpeak] erro: {e}")


def main():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    client.connect(BROKER, PORTA, 60)
    client.loop_start()

    ultimo_envio_ts = 0
    try:
        while True:
            leituras = ler_sensores()
            for nome, valor in leituras.items():
                payload = json.dumps(
                    {
                        "sensor": nome,
                        "valor": valor,
                        "unidade": SENSORES[nome][2],
                        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S"),
                    }
                )
                client.publish(f"{TOPICO_BASE}/{nome}", payload)
                print(f"[MQTT] {TOPICO_BASE}/{nome} -> {payload}")

            if time.time() - ultimo_envio_ts >= INTERVALO_THINGSPEAK:
                enviar_thingspeak(leituras)
                ultimo_envio_ts = time.time()

            time.sleep(2)
    except KeyboardInterrupt:
        print("Encerrando sensores...")
    finally:
        client.loop_stop()
        client.disconnect()


if __name__ == "__main__":
    main()
