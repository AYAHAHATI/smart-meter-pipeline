@echo off
rem ================================================================
rem  Etape 3.7 - Verification finale des chiffres
rem  Compare ce qui est dans Kafka avec ce qui est dans PostgreSQL :
rem   - chaque message Kafka doit etre en base EXACTEMENT une fois
rem  Lancer depuis le dossier du projet :  scripts\verifier_chiffres.bat
rem  Resultats : logs\verifier_chiffres.txt
rem ================================================================
chcp 65001 >nul
cd /d "%~dp0.."
if not exist logs mkdir logs
set LOG=logs\verifier_chiffres.txt

echo === Verification des chiffres - %date% %time% > %LOG%

echo [1] Kafka : dernier offset de chaque partition (= nombre de messages) >> %LOG%
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic meter-readings >> %LOG% 2>&1

echo [2] PostgreSQL : par partition, lignes / offsets distincts / plus grand offset / trous >> %LOG%
docker exec postgres psql -U pipeline -d energy -c "SELECT kafka_partition AS partition, COUNT(*) AS lignes, COUNT(DISTINCT kafka_offset) AS offsets_distincts, MAX(kafka_offset) + 1 AS offset_fin, MAX(kafka_offset) + 1 - COUNT(DISTINCT kafka_offset) AS messages_manquants FROM raw.meter_readings GROUP BY 1 ORDER BY 1;" >> %LOG% 2>&1

echo [3] Doublons (meme message Kafka enregistre deux fois) : doit etre 0 >> %LOG%
docker exec postgres psql -U pipeline -d energy -t -A -c "SELECT COUNT(*) FROM (SELECT 1 FROM raw.meter_readings GROUP BY kafka_partition, kafka_offset HAVING COUNT(*) > 1) d;" >> %LOG% 2>&1

echo [4] Anomalies par type >> %LOG%
docker exec postgres psql -U pipeline -d energy -c "SELECT COALESCE(anomaly_type, 'AUCUNE') AS type, COUNT(*), ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct FROM raw.meter_readings GROUP BY 1 ORDER BY 2 DESC;" >> %LOG% 2>&1

echo.
echo Verification terminee. Resultats dans %LOG%
type %LOG%
