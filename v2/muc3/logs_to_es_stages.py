"""Muc 3 (V2): ban sao cua spark-jobs/logs_to_es.py (V1 khong bi sua), them cac moc thoi gian de tach do tre theo giai doan.
Tham so: argv[1] = chu ky trigger (ms), mac dinh 1000. Moc them vao moi document:
  kafka_ts : thoi diem producer tao ban ghi (Kafka CreateTime, ms)
  t_batch  : luc driver Spark bat dau micro-batch (foreachBatch)
  t_bulk   : luc executor bat dau gui request _bulk chua document nay
stored_ts do ingest pipeline cua Elasticsearch gan. Moi cung dong ho cua mot may (cac container dung chung kernel)."""
import json, sys, time, urllib.request
from pyspark.sql import SparkSession, functions as F, types as T

KAFKA = 'kafka:29092'
TOPIC = 'logs'
ES = 'http://elasticsearch:9200'
INDEX_PREFIX = 'app-logs-'
TRIGGER_MS = int(sys.argv[1]) if len(sys.argv) > 1 else 1000

schema = T.StructType([
    T.StructField('run_id', T.StringType()), T.StructField('log_id', T.LongType()),
    T.StructField('service_id', T.StringType()), T.StructField('level', T.StringType()),
    T.StructField('message', T.StringType()), T.StructField('sent_ts', T.LongType())
])

def write_partition(rows):
    import urllib.request, time, json
    batch = []
    def flush():
        if not batch: return
        tb = int(time.time() * 1000)
        for x in batch: x[1]['t_bulk'] = tb
        body = ''.join(json.dumps({'index': {'_index': x[2], '_id': x[0]}}) + '\n' + json.dumps(x[1], ensure_ascii=False) + '\n' for x in batch).encode()
        req = urllib.request.Request(ES + '/_bulk', data=body, headers={'Content-Type': 'application/x-ndjson'}, method='POST')
        with urllib.request.urlopen(req, timeout=60) as response:
            result = json.loads(response.read())
        errors = [i for i in result.get('items', []) if i.get('index', {}).get('status', 500) >= 300]
        if errors: raise RuntimeError('Elasticsearch bulk errors: ' + str(errors[:3]))
        batch.clear()
    for row in rows:
        d = row.asDict(recursive=True)
        if d.get('run_id') is None or d.get('log_id') is None: continue
        doc_id = str(d['run_id']) + ':' + str(d['log_id'])
        batch.append((doc_id, d, INDEX_PREFIX + d['run_id'].lower()))
        if len(batch) >= 500: flush()
    flush()

def process_batch(df, epoch):
    tb = int(time.time() * 1000)
    df.withColumn('t_batch', F.lit(tb)).repartition(2).foreachPartition(write_partition)

spark = SparkSession.builder.appName('logs-kafka-to-elasticsearch').getOrCreate()
raw = (spark.readStream.format('kafka').option('kafka.bootstrap.servers', KAFKA)
       .option('subscribe', TOPIC).option('startingOffsets', 'latest')
       .option('failOnDataLoss', 'false').load())
parsed = raw.select(F.from_json(F.col('value').cast('string'), schema).alias('e'),
                    (F.col('timestamp').cast('double') * 1000).cast('long').alias('kafka_ts')).select('e.*', 'kafka_ts')
valid = parsed.filter(F.col('run_id').isNotNull() & F.col('log_id').isNotNull())
query = (valid.writeStream.outputMode('append').foreachBatch(process_batch)
         .option('checkpointLocation', '/tmp/spark-checkpoints/logs-to-es-cluster').trigger(processingTime=f'{TRIGGER_MS} milliseconds').start())
query.awaitTermination()
