#!/bin/sh
# Обёртка аддона: хранит базу и конфиг JacRed в /data (постоянный том Home Assistant)
set -eu
export TZ=Europe/Moscow

OPT=/data/options.json
mkdir -p /data/Data /data/config

# Первый запуск: перенести служебные файлы образа в постоянный том
if [ ! -f /data/Data/.seeded ]; then
  cp -a /app/Data/. /data/Data/
  touch /data/Data/.seeded
fi

# Список трекеров и интервал из настроек аддона
TRACKERS=$(sed -n 's/.*"synctrackers": *\[\([^]]*\)\].*/\1/p' "$OPT" | tr -d '" ')
[ -n "$TRACKERS" ] || TRACKERS="kinozal,rutracker,rutor,nnmclub,lostfilm"
TIMESYNC=$(sed -n 's/.*"timesync": *\([0-9]*\).*/\1/p' "$OPT")
[ -n "$TIMESYNC" ] || TIMESYNC=120

# Конфиг пересобирается при каждом старте из настроек аддона
cat > /data/config/init.yaml <<YAML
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
syncapi: "https://sync.jacred.stream"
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

# Подменить каталоги образа на постоянные
rm -rf /app/Data /app/config
ln -s /data/Data /app/Data
ln -s /data/config /app/config

cd /app
exec dumb-init -- /entrypoint.sh ./JacRed
