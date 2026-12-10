import json
import time
import requests

URL = "https://api.adsb.lol/v2/point/-33.393/-70.785/1"
SALIDA = "Evaluacion_Recuperativa/datos/observaciones_scl.jsonl"
CONSULTAS = 30
INTERVALO = 10

total_registros = 0

with open(SALIDA, "w", encoding="utf-8") as archivo:
    for i in range(1, CONSULTAS + 1):
        try:
            resp = requests.get(URL, timeout=15)
            resp.raise_for_status()
            data = resp.json()
            marca_now = data.get("now")
            aeronaves = data.get("ac", [])

            for ac in aeronaves:
                registro = {
                    "hex": ac.get("hex"),
                    "flight": ac.get("flight").strip() if isinstance(ac.get("flight"), str) else ac.get("flight"),
                    "alt_baro": ac.get("alt_baro"),
                    "gs": ac.get("gs"),
                    "lat": ac.get("lat"),
                    "lon": ac.get("lon"),
                    "now": marca_now
                }
                archivo.write(json.dumps(registro, ensure_ascii=False) + "\n")
                total_registros += 1

            print(f"[Consulta {i:02d}/{CONSULTAS}] now={marca_now} | aeronaves={len(aeronaves)} | acumulado={total_registros}", flush=True)
        except Exception as e:
            print(f"[Consulta {i:02d}/{CONSULTAS}] Error: {e}", flush=True)

        if i < CONSULTAS:
            time.sleep(INTERVALO)

print(f"\nCaptura finalizada. Total de observaciones guardadas: {total_registros}")
print(f"Archivo generado: {SALIDA}")
