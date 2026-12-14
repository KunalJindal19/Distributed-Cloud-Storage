#!/bin/sh
# Run by the elk-setup Job after every "make elk-up": prepares Elasticsearch (retention, field types)
# and Kibana (data view, dashboard). Safe to run again: everything is overwritten in place.
set -eu
ES=http://elasticsearch:9200
KB=http://kibana:5601
D=/setup

until curl -fs "$ES/_cluster/health?wait_for_status=yellow&timeout=5s" > /dev/null; do
    echo "waiting for Elasticsearch..."; sleep 5
done
echo "retention policy:";  curl -fsS -X PUT "$ES/_ilm/policy/objectstore-logs" \
    -H 'Content-Type: application/json' --data-binary @"$D/ilm-policy.json"; echo
echo "index template:";    curl -fsS -X PUT "$ES/_index_template/objectstore-logs" \
    -H 'Content-Type: application/json' --data-binary @"$D/index-template.json"; echo

# An index created before the template existed has guessed field types (text instead of keyword):
# searches and charts on its fields find nothing. Only its own logs can be in it, so it is removed
# and recreated, with the right types, by the next line Logstash writes.
for index in $(curl -fsS "$ES/_cat/indices/objectstore-logs-*?h=index"); do
    if curl -fsS "$ES/$index/_mapping/field/level" | grep -q '"type":"text"'; then
        echo "removing $index: created before the index template, its fields have the wrong types"
        curl -fsS -X DELETE "$ES/$index" > /dev/null
    fi
done

# Kibana answers /api/status with 503 until it is available.
until curl -fs "$KB/api/status" > /dev/null; do
    echo "waiting for Kibana..."; sleep 10
done
out=$(curl -sS -X POST "$KB/api/saved_objects/_import?overwrite=true" -H 'kbn-xsrf: true' \
    --form file=@"$D/kibana-objects.ndjson")
echo "dashboard import: $out"
echo "$out" | grep -q '"success":true' || { echo "the Kibana import failed"; exit 1; }

curl -fsS -X POST "$KB/api/data_views/default" -H 'kbn-xsrf: true' -H 'Content-Type: application/json' \
    -d '{"data_view_id":"objectstore-logs","force":true}' > /dev/null
echo "done: open http://kibana.local/app/dashboards#/view/objectstore-overview"
