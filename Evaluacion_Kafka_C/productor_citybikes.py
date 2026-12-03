import json
import os
import time
from datetime import datetime, timezone
import requests
from kafka import KafkaProducer

URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
BROKER = os.getenv("KAFKA_BOOTSTRAP_HOST", "172.27.1.16:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "bicing_saturacion_derianmichelhernandez-ship-it")
CICLOS = int(os.getenv("CICLOS", "2"))
INTERVALO = int(os.getenv("INTERVALO", "15"))

def consultar_y_publicar(productor, ciclo):
    respuesta = requests.get(URL, timeout=20)
    respuesta.raise_for_status()
    estaciones = respuesta.json().get("data", {}).get("stations", [])
    hora = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"\n[Ciclo {ciclo}/{CICLOS} - {hora}] Estaciones obtenidas desde Citybikes: {len(estaciones)}")

    publicados = 0
    for est in estaciones:
        station_id = est.get("station_id")
        num_bikes = est.get("num_bikes_available")
        num_docks = est.get("num_docks_available")
        last_reported = est.get("last_reported")

        if station_id is None or num_docks is None or last_reported is None:
            continue

        registro = {
            "station_id": str(station_id),
            "num_bikes_available": int(num_bikes) if num_bikes is not None else 0,
            "num_docks_available": int(num_docks),
            "last_reported": int(last_reported)
        }

        confirmacion = productor.send(
            TOPICO, key=registro["station_id"], value=registro
        ).get(timeout=20)
        publicados += 1

        if publicados <= 8 or publicados == len(estaciones):
            print(
                f"Publicado: station_id={registro['station_id']} | "
                f"docks={registro['num_docks_available']} | "
                f"last_reported={registro['last_reported']} | "
                f"particion={confirmacion.partition} | offset={confirmacion.offset}"
            )

    productor.flush()
    print(f"[Ciclo {ciclo}] Publicacion finalizada en '{TOPICO}'. Total publicados: {publicados}")

def main():
    productor = KafkaProducer(
        bootstrap_servers=BROKER,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all"
    )
    try:
        for ciclo in range(1, CICLOS + 1):
            consultar_y_publicar(productor, ciclo)
            if ciclo < CICLOS:
                print(f"Esperando {INTERVALO} segundos para la siguiente consulta...")
                time.sleep(INTERVALO)
    finally:
        productor.close()

if __name__ == "__main__":
    main()
