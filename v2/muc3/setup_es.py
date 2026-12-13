import json, urllib.request
ES = 'http://elasticsearch:9200'
def call(path, method, body):
    req = urllib.request.Request(ES + path, data=json.dumps(body).encode(), headers={'Content-Type': 'application/json'}, method=method)
    print(path, urllib.request.urlopen(req, timeout=30).status)
call('/_ingest/pipeline/logs-ingest-time', 'PUT', {'description': 'Stamp the time Elasticsearch receives each log', 'processors': [{'set': {'field': 'stored_ts', 'value': '{{_ingest.timestamp}}', 'override': True}}]})
call('/_index_template/logs-benchmark-template', 'PUT', {'index_patterns': ['app-logs-*'], 'priority': 500,
  'template': {'settings': {'number_of_shards': 1, 'number_of_replicas': 0, 'refresh_interval': '1s', 'default_pipeline': 'logs-ingest-time'},
   'mappings': {'properties': {'run_id': {'type': 'keyword'}, 'log_id': {'type': 'long'}, 'service_id': {'type': 'keyword'}, 'level': {'type': 'keyword'},
   'message': {'type': 'text'}, 'sent_ts': {'type': 'date', 'format': 'epoch_millis'}, 'stored_ts': {'type': 'date'},
   'kafka_ts': {'type': 'long'}, 't_batch': {'type': 'long'}, 't_bulk': {'type': 'long'}}}}})
