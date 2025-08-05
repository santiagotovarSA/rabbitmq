``` bash
kubectl create secret generic drain-rabbit-secrets \
  --namespace cron-etl \
  --from-literal=PG_USER=admin \
  --from-literal=PG_PASSWORD=asdasdasdasd \
  --from-literal=MQTT_USER=default_user \
  --from-literal=MQTT_PASSWORD=fqweqweqweqwewqeqweqwe
```
