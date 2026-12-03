#!/bin/sh
# Обёртка аддона: JacRed работает из /data (постоянный том Home Assistant).
# Все пути у JacRed относительные (Data/..., init.yaml, wwwroot/),
# поэтому достаточно запустить его с рабочим каталогом /data.
set -eu
export TZ=Europe/Moscow

OPT=/data/options.json
mkdir -p /data/Data

# Первый запуск: перенести служебные файлы образа в постоянный том
if [ ! -f /data/Data/.seeded ]; then
  cp -a /app/Data/. /data/Data/ 2>/dev/null || true
  touch /data/Data/.seeded
fi
mkdir -p /data/Data/fdb /data/Data/temp /data/Data/log /data/Data/tracks

# Веб-интерфейс берётся из образа
ln -sfn /app/wwwroot /data/wwwroot

# Список трекеров и интервал из настроек аддона
TRACKERS=$(sed -n 's/.*"synctrackers": *\[\([^]]*\)\].*/\1/p' "$OPT" | tr -d '" ')
[ -n "$TRACKERS" ] || TRACKERS="kinozal,rutracker,rutor,nnmclub,lostfilm"
TIMESYNC=$(sed -n 's/.*"timesync": *\([0-9]*\).*/\1/p' "$OPT")
[ -n "$TIMESYNC" ] || TIMESYNC=120
SYNCAPI=$(sed -n 's/.*"syncapi": *"\([^"]*\)".*/\1/p' "$OPT")
[ -n "$SYNCAPI" ] || SYNCAPI="https://jac.red"
SYNCAPI=${SYNCAPI%/}

# Конфиг пересобирается при каждом старте из настроек аддона
cat > /data/init.yaml <<YAML
listenip: any
listenport: 9117
apikey: ""
devkey: ""
mergeduplicates: true
mergenumduplicates: true
openstats: true
opensync: false
web: true
maxreadfile: 250
fdbPathLevels: 2
syncapi: "${SYNCAPI}"
synctrackers: [${TRACKERS}]
disable_trackers: []
syncsport: false
syncspidr: false
timeSync: ${TIMESYNC}
timeStatsUpdate: 15
flaresolverr:
  enable: false
cffetch:
  enable: false
YAML
rm -f /data/init.conf

echo "JacRed: источник ${SYNCAPI}, трекеры [${TRACKERS}], синхронизация каждые ${TIMESYNC} мин"
cd /data
exec dumb-init -- /app/JacRed
