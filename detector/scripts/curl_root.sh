MEASUREMENT_ID=10314
curl -G "https://atlas.ripe.net/api/v2/measurements/$MEASUREMENT_ID/results/" --data-urlencode "start=$(date -u -d '2 minutes ago' +%s)" --data-urlencode "stop=$(date -u +%s)" --data-urlencode "format=json" >> "${MEASUREMENT_ID}_2min.json"
cat "${MEASUREMENT_ID}_2min.json" |jq '.'|grep RDATA -A1 |sort|uniq -c|sort -nr

