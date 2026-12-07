@echo off
rem ================================================================
rem  Etape 3.6 - Test 2 : effacer le checkpoint et forcer Spark a tout relire
rem  Lancer depuis le dossier du projet :  scripts\test_rejeu.bat
rem  Resultats : logs\test_rejeu.txt
rem ================================================================
chcp 65001 >nul
cd /d "%~dp0.."
if not exist logs mkdir logs
set LOG=logs\test_rejeu.txt

echo === Test de rejeu complet - %date% %time% > %LOG%
echo Le test dure environ 2 minutes 30. Ne fermez pas cette fenetre.

echo [1] Lignes en base AVANT : >> %LOG%
docker exec postgres psql -U pipeline -d energy -t -A -c "SELECT COUNT(*) FROM raw.meter_readings;" >> %LOG% 2>&1

echo [2] Arret et suppression du conteneur Spark >> %LOG%
docker compose stop spark >> %LOG% 2>&1
docker compose rm -f spark >> %LOG% 2>&1

echo [3] Suppression du checkpoint (Spark perd sa memoire) >> %LOG%
docker volume rm smart-meter-pipeline_spark_checkpoints >> %LOG% 2>&1

echo [4] Redemarrage de Spark : il relit tout le topic depuis le debut >> %LOG%
docker compose up -d spark >> %LOG% 2>&1
echo Spark relit tout le topic...
powershell -NoProfile -Command "Start-Sleep -Seconds 120"

echo [5] Lignes en base APRES : >> %LOG%
docker exec postgres psql -U pipeline -d energy -t -A -c "SELECT COUNT(*) FROM raw.meter_readings;" >> %LOG% 2>&1
echo [6] Offsets Kafka : >> %LOG%
docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic meter-readings >> %LOG% 2>&1
echo [7] Logs de Spark (40 dernieres lignes) : >> %LOG%
docker compose logs --tail 40 spark >> %LOG% 2>&1

echo.
echo Test termine. Resultats dans %LOG%
pause
