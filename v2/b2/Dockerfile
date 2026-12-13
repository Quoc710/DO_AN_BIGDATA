FROM confluentinc/cp-kafka-connect:7.6.1
RUN confluent-hub install --no-prompt confluentinc/kafka-connect-elasticsearch:latest \
 && confluent-hub install --no-prompt confluentinc/connect-transforms:latest \
 && grep -H '"version"' /usr/share/confluent-hub-components/*/manifest.json | tee /usr/share/confluent-hub-components/VERSIONS.txt
