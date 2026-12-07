@echo off
rem ================================================================
rem  Etape 3.6 - Test 1 : panne de Spark pendant l'envoi des mesures
rem  Lancer depuis le dossier du projet :  scripts\test_panne.bat
rem  Resultats : logs\test_panne.txt et logs\simulateur_test_panne.txt
rem ================================================================
chcp 65001 >nul
cd /d "%~dp0.."
if not exist logs mkdir logs
set LOG=logs\test_panne.txt

echo === Test de panne - %date% %time% > %LOG%
echo Le test dure environ 3 minutes. Ne fermez pas cette fenetre.

echo [0] On s'assure que Spark tourne >> %LOG%
docker compose up -d spark >> %LOG% 2>&1
powershell -NoProfile -Command "Start-Sleep -Seconds 30"

echo [1] Lignes en base AVANT le test : >> %LOG%
docker exec postgres psql -U pipeline -d energy -t -A -c "SELECT COUNT(*) FROM raw.meter_readings;" >> %LOG% 2>&1

echo [2] Demarrage du simulateur pour 90 secondes >> %LOG%
start "simulateur" /b cmd /c ".venv\Scripts\python.exe -u producer\meter_producer.py --duration 90 > logs\simulateur_test_panne.txt 2>&1"
powershell -NoProfile -Command "Start-Sleep -Seconds 20"

echo [3] PANNE : docker kill spark (a %time%) >> %LOG%
echo PANNE de Spark...
docker kill spark >> %LOG% 2>&1
powershell -NoProfile -Command "Start-Sleep -Seconds 30"

echo [4] Redemarrage de Spark (a %time%) >> %LOG%
echo Redemarrage de Spark...
docker compose start spark >> %LOG% 2>&1

echo Attente de la fin du simulateur et du rattrapage de Spark...
powershell -NoProfile -Command "Start-Sleep -Seconds 100"

echo [5] Lignes en base APRES le test : >> %LOG%
docker exec postgres psql -U pipeline -d energy -t -A -c "SELECT COUNT(*) FROM raw.meter_readings;" >> %LOG% 2>&1
echo [6] Anomalies par type : >> %LOG%
docker exec postgres psql -U pipeline -d energy -c "SELECT COALESCE(anomaly_type, 'AUCUNE') AS type, COUNT(*) FROM raw.meter_readings GROUP BY 1 ORDER BY 2 DESC;" >> %LOG% 2>&1
echo [7] Offsets Kafka (fin de chaque partition) : >> %LOG%
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic meter-readings >> %LOG% 2>&1
echo [8] Logs de Spark (80 dernieres lignes) : >> %LOG%
docker compose logs --tail 80 spark >> %LOG% 2>&1

echo.
echo Test termine. Resultats dans %LOG%
pause
