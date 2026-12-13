FROM confluentinc/cp-kafka-connect:7.6.1
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-elasticsearch:16.0.1 \
 && confluent-hub install --no-prompt confluentinc/connect-transforms:1.6.4 \
 && grep -H '"version"' /usr/share/confluent-hub-components/*/manifest.json | tee /usr/share/confluent-hub-components/VERSIONS.txt
