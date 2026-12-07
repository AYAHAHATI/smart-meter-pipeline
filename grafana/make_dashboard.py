# Génère grafana/dashboards/smart_meter.json (lancer : python grafanamake_dashboard.py grafanadashboardssmart_meter.json)
import json, sys

DS = {"type": "grafana-postgresql-datasource", "uid": "energy-pg"}
pid = 0


def target(sql, fmt="table"):
    return {"refId": "A", "datasource": DS, "rawQuery": True, "editorMode": "code",
            "format": fmt, "rawSql": sql.strip()}


def panel(kind, title, x, y, w, h, sql, fmt="table", desc="", field=None, options=None):
    global pid
    pid += 1
    return {"id": pid, "type": kind, "title": title, "description": desc, "datasource": DS,
            "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "targets": [target(sql, fmt)],
            "fieldConfig": {"defaults": field or {}, "overrides": []},
            "options": options or {}}


def thresholds(*steps):
    return {"mode": "absolute",
            "steps": [{"color": c, "value": v} for v, c in steps]}


def stat(title, x, sql, desc, unit="none", th=None, color_mode="value"):
    return panel("stat", title, x, 0, 6, 4, sql, desc=desc,
                 field={"unit": unit, "color": {"mode": "thresholds"},
                        "thresholds": th or thresholds((None, "blue"))},
                 options={"colorMode": color_mode, "graphMode": "none", "textMode": "value",
                          "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False}})


panels = [
    stat("Mesures reçues (dernière minute)", 0, """
SELECT count(*) AS "mesures"
FROM raw.meter_readings
WHERE ingested_at > now() - interval '1 minute'
""", "Lignes écrites par Spark dans raw.meter_readings pendant la dernière minute (≈ 3 000 quand le simulateur tourne).",
         th=thresholds((None, "red"), (1, "orange"), (2000, "green"))),
    stat("Fraîcheur des données", 6, """
SELECT extract(epoch FROM now() - max(ingested_at)) AS "secondes"
FROM raw.meter_readings
""", "Temps écoulé depuis la dernière écriture de Spark. Rouge au-delà de 5 minutes : simulateur ou Spark arrêté.",
         unit="s", th=thresholds((None, "green"), (60, "orange"), (300, "red"))),
    stat("Compteurs actifs", 12, """
SELECT count(*) FILTER (WHERE status <> 'SILENCIEUX') AS "actifs"
FROM marts.dim_meters
""", "Compteurs qui ont envoyé une mesure dans les 5 dernières minutes (table marts.dim_meters, mise à jour par dbt).",
         th=thresholds((None, "red"), (40, "orange"), (50, "green"))),
    stat("Anomalies sur la période", 18, """
SELECT count(*) AS "anomalies"
FROM marts.fct_anomalies
WHERE $__timeFilter(event_time)
""", "Nombre d'anomalies détectées par Spark sur la période choisie en haut à droite.",
         th=thresholds((None, "orange"))),

    panel("timeseries", "Consommation par ville (kWh par minute)", 0, 4, 16, 9, """
SELECT
  $__timeGroupAlias(event_time, '1m'),
  region AS metric,
  sum(consumption_kwh) FILTER (WHERE consumption_kwh >= 0) AS value
FROM staging.stg_meter_readings
WHERE $__timeFilter(event_time)
  AND event_time < date_trunc('minute', now())   -- la minute en cours est incomplète
GROUP BY 1, 2
ORDER BY 1
""", fmt="time_series", desc="Somme des consommations valides par minute (les valeurs négatives sont exclues).",
          field={"unit": "kwatth", "custom": {"lineWidth": 2, "fillOpacity": 10, "showPoints": "never"}},
          options={"legend": {"displayMode": "list", "placement": "bottom"},
                   "tooltip": {"mode": "multi", "sort": "desc"}}),
    panel("barchart", "Consommation totale par ville", 16, 4, 8, 9, """
SELECT region AS "Ville", round(sum(total_kwh), 1) AS "kWh"
FROM marts.fct_region_hourly
WHERE event_hour >= date_trunc('hour', $__timeFrom()::timestamptz)
  AND event_hour <= $__timeTo()::timestamptz
GROUP BY region
ORDER BY 2 DESC
""", desc="Calculé à partir de marts.fct_region_hourly (dbt) : heures entières couvertes par la période.",
          field={"unit": "kwatth", "color": {"mode": "palette-classic"}},
          options={"orientation": "horizontal", "showValue": "always", "legend": {"showLegend": False},
                   "colorByField": "Ville", "xTickLabelRotation": 0}),

    panel("timeseries", "Anomalies par type (par minute)", 0, 13, 12, 8, """
SELECT
  $__timeGroupAlias(event_time, '1m'),
  anomaly_type AS metric,
  count(*) AS value
FROM marts.fct_anomalies
WHERE $__timeFilter(event_time)
GROUP BY 1, 2
ORDER BY 1
""", fmt="time_series",
          field={"custom": {"drawStyle": "bars", "fillOpacity": 80, "stacking": {"mode": "normal"},
                            "lineWidth": 1}, "decimals": 0},
          options={"legend": {"displayMode": "list", "placement": "bottom"},
                   "tooltip": {"mode": "multi"}}),
    panel("timeseries", "Tension (V) : moyenne, minimum, maximum", 12, 13, 12, 8, """
SELECT
  $__timeGroupAlias(event_time, '1m'),
  avg(voltage_v) AS "moyenne",
  min(voltage_v) AS "minimum",
  max(voltage_v) AS "maximum"
FROM staging.stg_meter_readings
WHERE $__timeFilter(event_time)
  AND event_time < date_trunc('minute', now())
GROUP BY 1
ORDER BY 1
""", fmt="time_series", desc="Plage normale : 207 V à 253 V (230 V ± 10 %). Les zones rouges sont hors norme.",
          field={"unit": "volt", "custom": {"showPoints": "never",
                                             "thresholdsStyle": {"mode": "area"}},
                 "thresholds": thresholds((None, "red"), (207, "transparent"), (253, "red"))},
          options={"legend": {"displayMode": "list", "placement": "bottom"},
                   "tooltip": {"mode": "multi"}}),

    panel("table", "Dernières anomalies", 0, 21, 14, 10, """
SELECT
  event_time      AS "Heure",
  meter_id        AS "Compteur",
  region          AS "Ville",
  anomaly_type    AS "Type",
  severity        AS "Gravité",
  consumption_kwh AS "kWh",
  voltage_v       AS "Tension (V)",
  spike_ratio     AS "x normale"
FROM marts.fct_anomalies
WHERE $__timeFilter(event_time)
ORDER BY event_time DESC
LIMIT 50
""", field={"custom": {"align": "auto"}},
          options={"showHeader": True, "cellHeight": "sm"}),
    panel("table", "Compteurs les plus anormaux", 14, 21, 10, 10, """
SELECT
  meter_id         AS "Compteur",
  region           AS "Ville",
  avg_power_kw     AS "Puissance moy. (kW)",
  nb_anomalies     AS "Anomalies",
  anomaly_rate_pct AS "Taux (%)",
  status           AS "Statut"
FROM marts.dim_meters
ORDER BY anomaly_rate_pct DESC
LIMIT 15
""", desc="Profil de chaque compteur depuis le début (marts.dim_meters).",
          options={"showHeader": True, "cellHeight": "sm"}),
]

# Couleurs : gravité et statut
panels[-2]["fieldConfig"]["overrides"] = [{
    "matcher": {"id": "byName", "options": "Gravité"},
    "properties": [{"id": "custom.cellOptions", "value": {"type": "color-background"}},
                   {"id": "mappings", "value": [{"type": "value", "options": {
                       "CRITIQUE": {"color": "red", "index": 0},
                       "ELEVEE": {"color": "orange", "index": 1},
                       "MOYENNE": {"color": "yellow", "index": 2}}}]}]}]
panels[-1]["fieldConfig"]["overrides"] = [{
    "matcher": {"id": "byName", "options": "Statut"},
    "properties": [{"id": "custom.cellOptions", "value": {"type": "color-text"}},
                   {"id": "mappings", "value": [{"type": "value", "options": {
                       "OK": {"color": "green", "index": 0},
                       "A SURVEILLER": {"color": "orange", "index": 1},
                       "SILENCIEUX": {"color": "red", "index": 2}}}]}]}]

dashboard = {
    "uid": "smart-meter",
    "title": "Compteurs intelligents - temps réel",
    "description": "Kafka -> Spark -> PostgreSQL -> dbt -> Grafana",
    "tags": ["smart-meter", "temps-reel"],
    "timezone": "browser",
    "editable": True,
    "refresh": "10s",
    "time": {"from": "now-30m", "to": "now"},
    "timepicker": {"refresh_intervals": ["5s", "10s", "30s", "1m", "5m"]},
    "schemaVersion": 39,
    "version": 1,
    "panels": panels,
}

with open(sys.argv[1], "w", encoding="utf-8") as f:
    json.dump(dashboard, f, ensure_ascii=False, indent=2)
    f.write("\n")
print("panels:", len(panels))
