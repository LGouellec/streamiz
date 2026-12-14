# Monitoring Stream Applications

## Metrics

The Streamiz library reports a variety of metrics through his own registry. You have to specify a <a href="stream-configuration.html#optional-configuration-parameters" rel="stylesheet">metric reporter</a> (see `IStreamConfig.MetricsReporter`) to export all metrics to a different layer (Prometheus, Elastic, ...). This reporter will be triggered every `IStreamConfig.MetricsIntervalMs` (minimium and default : 30 seconds).

Streamiz provide two implementations :
- one for Prometheus. See `Streamiz.Kafka.Net.Metrics.Prometheus` package. 
- an other for OpenTelemetry. See `Streamiz.Kafka.Net.Metrics.OpenTelemetry` package. 

Each package provide an extension method to specify settings.

Example with the `Prometheus` exporter :

``` csharp
var config = new StreamConfig<StringSerDes, StringSerDes>();
config.ApplicationId = "test-app2";
config.BootstrapServers = "localhost:9092";
config.MetricsRecording = MetricsRecordingLevel.DEBUG;
// Run a http endpoint to 9090 and expose metrics to prometheus format
// Expose librdkafka metrics too !
config.UsePrometheusReporter(9090, true);
```

### Accessing Metrics

The entire metrics registry of a KafkaStream instance can be accessed read-only through the method `KafkaStream.Metrics()`. The metrics registry will contain all the available metrics listed below.

### Configuring Metrics Granularity

By default Streamiz has metrics with two recording levels: INFO and DEBUG. The `DEBUG` level records most metrics, while the `INFO` level records only some of them. Use the `IStreamConfig.MetricsRecording` configuration option to specify which metrics you want collected, see <a href="stream-configuration.html#metricsrecording" rel="stylesheet">configuration parameters</a>.

### Application metrics

All the following metrics have a recording level of `INFO`.

**Sensor : stream-metrics.sensor.app-info, Type : stream-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">version</span>        | The version of the Streamiz client       | application_id,version  |
| <span style="color: #06389C; font-weight: bold;">application_id</span>        | The application ID of the Streamiz client        | application_id      |
| <span style="color: #06389C; font-weight: bold;">topology_description</span>        | The description of the topology executed in the Streamiz client        | application_id,topology_description      |
| <span style="color: #06389C; font-weight: bold;">state</span>        | The state of the Streamiz client (1 = running, 0 = stopped)        | application_id      |
| <span style="color: #06389C; font-weight: bold;">stream_threads</span>        | The number of stream threads that are running or participating in rebalance        | application_id      |

### Thread metrics

All the following metrics have a recording level of `INFO`.

**Sensor : internal.[THREAD_ID].sensor.thread-start-time, Type : stream-thread-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">thread-start-time</span>        | The time that the thread was started       | thread_id  |

**Sensor : internal.[THREAD_ID].sensor.task-created, Type : stream-thread-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">task-created-total</span>        | The total number of newly created tasks        | thread_id  |
| <span style="color: #06389C; font-weight: bold;">task-created-rate</span>        | The average per-second number of newly created tasks       | thread_id  |

**Sensor : internal.[THREAD_ID].sensor.task-closed, Type : stream-thread-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">task-closed-total</span>        | The total number of closed tasks        | thread_id  |
| <span style="color: #06389C; font-weight: bold;">task-closed-rate</span>        | The average per-second number of closed tasks       | thread_id  |

**Sensor : internal.[THREAD_ID].sensor.commit, Type : stream-thread-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">commit-total</span>        | The total number of calls to commit        | thread_id  |
| <span style="color: #06389C; font-weight: bold;">commit-rate</span>        | The average per-second number of calls to commit       | thread_id  |
| <span style="color: #06389C; font-weight: bold;">commit-latency-avg</span>        | The average commit latency       | thread_id  |
| <span style="color: #06389C; font-weight: bold;">commit-latency-max</span>        | The maximum commit latency       | thread_id  |

**Sensor : internal.[THREAD_ID].sensor.poll, Type : stream-thread-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">poll-total</span>        | The total number of calls to poll        | thread_id  |
| <span style="color: #06389C; font-weight: bold;">poll-rate</span>        | The average per-second number of calls to poll       | thread_id  |
| <span style="color: #06389C; font-weight: bold;">poll-latency-avg</span>        | The average poll latency       | thread_id  |
| <span style="color: #06389C; font-weight: bold;">poll-latency-max</span>        | The maximum poll latency       | thread_id  |

**Sensor : internal.[THREAD_ID].sensor.poll-records, Type : stream-thread-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">poll-records-max</span>        | The maximum number of records polled from consumer within an iteration       | thread_id  |
| <span style="color: #06389C; font-weight: bold;">poll-records-avg</span>        | The average number of records polled from consumer within an iteration       | thread_id  |

**Sensor : internal.[THREAD_ID].sensor.process-records, Type : stream-thread-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">process-records-max</span>        | The maximum number of records processed from consumer within an iteration        | thread_id  |
| <span style="color: #06389C; font-weight: bold;">process-records-avg</span>        | The average number of records processed from consumer within an iteration       | thread_id  |

**Sensor : internal.[THREAD_ID].sensor.process-rate, Type : stream-thread-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">process-rate-rate</span>        | The average per-second number of calls to process        | thread_id  |
| <span style="color: #06389C; font-weight: bold;">process-rate-total</span>       | The total number of calls to process       | thread_id  |

**Sensor : internal.[THREAD_ID].sensor.process-latency, Type : stream-thread-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">process-latency-avg</span>        | The average process latency        | thread_id  |
| <span style="color: #06389C; font-weight: bold;">process-latency-max</span>       | The maximum process latency       | thread_id  |

**Sensor : internal.[THREAD_ID].sensor.process-ratio, Type : stream-thread-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">process-ratio</span>        | The fraction of time the thread spent on processing active tasks        | thread_id  |

**Sensor : internal.[THREAD_ID].sensor.poll-ratio, Type : stream-thread-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">poll-ratio</span>        | The fraction of time the thread spent on polling records from consumer        | thread_id  |

**Sensor : internal.[THREAD_ID].sensor.commit-ratio, Type : stream-thread-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">commit-ratio</span>        | The fraction of time the thread spent on committing all tasks        | thread_id  |

### Task metrics

All the following metrics have a recording level of `DEBUG`.

**Sensor : internal.[THREAD_ID].task.[TASK_ID].sensor.process-latency, Type : stream-task-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">process-latency-avg</span>        | The average latency of calls to process        | thread_id,task_id  |
| <span style="color: #06389C; font-weight: bold;">process-latency-max</span>       | The maximum latency of calls to process        | thread_id,task_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].sensor.enforced-processing, Type : stream-task-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">enforced-processing-total</span>        | The total number of occurrences of enforced-processing operations        | thread_id,task_id  |
| <span style="color: #06389C; font-weight: bold;">enforced-processing-rate</span>        | The average number of occurrences of enforced-processing operations per second       | thread_id,task_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].sensor.process, Type : stream-task-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">process-rate</span>        | The average number of calls to process per second        | thread_id,task_id  |
| <span style="color: #06389C; font-weight: bold;">process-total</span>       | The total number of calls to process        | thread_id,task_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].sensor.commit, Type : stream-task-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">commit-rate</span>        | The average number of calls to commit per second        | thread_id,task_id  |
| <span style="color: #06389C; font-weight: bold;">commit-total</span>       | The total number of calls to commit        | thread_id,task_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].sensor.dropped-records, Type : stream-task-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">dropped-records-rate</span>        | The average number of dropped records per second        | thread_id,task_id  |
| <span style="color: #06389C; font-weight: bold;">dropped-records-total</span>       | The total number of dropped records        | thread_id,task_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].sensor.active-buffer-count, Type : stream-task-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">active-buffer-count</span>        | The count of buffered records that are polled from consumer and not yet processed for this active task        | thread_id,task_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].sensor.restoration-records, Type : stream-task-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">restoration-records</span>        | The count of records not restored yet for this active task        | thread_id,task_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].sensor.active-restoration, Type : stream-task-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">active-restoration</span>        | Indicate if the active task is in restoration or not (1 = restoration in progress, 0 = restoration done)        | thread_id,task_id  |

### Processor metrics

All the following metrics have a recording level of `DEBUG`.

**Sensor : internal.[THREAD_ID].task.[TASK_ID].node.[PROCESSOR_NODE_ID].sensor.process, Type : stream-processor-node-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">process-rate</span>        | The average number of calls to process per second        | thread_id,task_id,processor_node_id  |
| <span style="color: #06389C; font-weight: bold;">process-total</span>       | The total number of calls to process        | thread_id,task_id,processor_node_id  |

### State store metrics

All the following metrics have a recording level of `DEBUG`. The `store-scope` value is specified in `IStoreSupplier.MetricsScope` for the user’s customized state stores; for built-in state stores, currently we have:
- in-memory_state
- in-memory-window_state
- rocksdb_state (for RocksDB backed key-value store)
- rocksdb-window_state (for RocksDB backed window store)


**Sensor : internal.[THREAD_ID].task.[TASK_ID].store.[STORE_NAME].sensor.put, Type : stream-state-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">put-rate</span>        | The average number of calls to put per second        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-avg</span>       | The average latency of calls to put        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-max</span>       | The maximum latency of calls to put        | thread_id,task_id,[STORE-TYPE]_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].store.[STORE_NAME].sensor.put-if-absent, Type : stream-state-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">put-rate</span>        | The average number of calls to put-if-absent per second        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-avg</span>       | The average latency of calls to put-if-absent        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-max</span>       | The maximum latency of calls to put-if-absent        | thread_id,task_id,[STORE-TYPE]_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].store.[STORE_NAME].sensor.put-all, Type : stream-state-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">put-rate</span>        | The average number of calls to put-all per second        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-avg</span>       | The average latency of calls to put-all        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-max</span>       | The maximum latency of calls to put-all        | thread_id,task_id,[STORE-TYPE]_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].store.[STORE_NAME].sensor.get, Type : stream-state-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">put-rate</span>        | The average number of calls to get per second        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-avg</span>       | The average latency of calls to get        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-max</span>       | The maximum latency of calls to get        | thread_id,task_id,[STORE-TYPE]_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].store.[STORE_NAME].sensor.fetch, Type : stream-state-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">put-rate</span>        | The average number of calls to fetch per second        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-avg</span>       | The average latency of calls to fetch        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-max</span>       | The maximum latency of calls to fetch        | thread_id,task_id,[STORE-TYPE]_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].store.[STORE_NAME].sensor.all, Type : stream-state-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">put-rate</span>        | The average number of calls to all per second        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-avg</span>       | The average latency of calls to all        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-max</span>       | The maximum latency of calls to all        | thread_id,task_id,[STORE-TYPE]_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].store.[STORE_NAME].sensor.range, Type : stream-state-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">put-rate</span>        | The average number of calls to range per second        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-avg</span>       | The average latency of calls to range        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-max</span>       | The maximum latency of calls to range        | thread_id,task_id,[STORE-TYPE]_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].store.[STORE_NAME].sensor.flush, Type : stream-state-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">put-rate</span>        | The average number of calls to flush per second        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-avg</span>       | The average latency of calls to flush        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-max</span>       | The maximum latency of calls to flush        | thread_id,task_id,[STORE-TYPE]_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].store.[STORE_NAME].sensor.delete, Type : stream-state-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">put-rate</span>        | The average number of calls to delete per second        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-avg</span>       | The average latency of calls to delete        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-max</span>       | The maximum latency of calls to delete        | thread_id,task_id,[STORE-TYPE]_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].store.[STORE_NAME].sensor.remove, Type : stream-state-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">put-rate</span>        | The average number of calls to remove per second        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-avg</span>       | The average latency of calls to remove        | thread_id,task_id,[STORE-TYPE]_id  |
| <span style="color: #06389C; font-weight: bold;">put-max</span>       | The maximum latency of calls to remove        | thread_id,task_id,[STORE-TYPE]_id  |

### RocksDb metrics

*Not available for now, stay tuned works in progress*


### Librdkafka metrics

Only main consumer and producer librdkafka statistics are exposed for now in Streamiz application. All the following metrics have a recording level of `INFO`.

#### Main consumer

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.messages-consumed-total, Type : librdkafka-consumer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">messages-consumed-total</span>        | Total number of messages consumed, not including ignored messages (due to offset, etc), from Kafka brokers        | librdkafka_client_id, application_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.bytes-consumed-total, Type : librdkafka-consumer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">bytes-consumed-total</span>        | Total number of bytes received from Kafka brokers        | librdkafka_client_id, application_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.ops-waiting-queue-total, Type : librdkafka-consumer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">ops-waiting-queue-total</span>        | Number of ops (callbacks, events, etc) waiting in queue for application to serve with rd_kafka_poll().        | librdkafka_client_id, application_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.responses-received-total, Type : librdkafka-consumer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">responses-received-total</span>        | Total number of responses received from Kafka brokers.        | librdkafka_client_id, application_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.responses-bytes-received-total, Type : librdkafka-consumer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">responses-bytes-received-total</span>        | Total number of reponses bytes received from Kafka brokers.        | librdkafka_client_id, application_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.time-rebalance-age, Type : librdkafka-consumer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">time-rebalance-age</span>        | Time elapsed since last rebalance (assign or revoke) (milliseconds).        | librdkafka_client_id, application_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.rebalance-total, Type : librdkafka-consumer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">rebalance-total</span>        | Total number of rebalances (assign or revoke).        | librdkafka_client_id, application_id  |

##### Broker metrics

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-responses-received-total, Type : librdkafka-consumer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-responses-received-total</span>        | Total number of responses received.        | librdkafka_client_id, application_id, broker_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-responses-bytes-received-total, Type : librdkafka-consumer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-responses-bytes-received-total</span>        | Total number of bytes received.        | librdkafka_client_id, application_id, broker_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-error-received-total, Type : librdkafka-consumer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-error-received-total</span>        | Total number of receive errors.        | librdkafka_client_id, application_id, broker_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-connection-total, Type : librdkafka-consumer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-connection-total</span>        | Number of connection attempts, including successful and failed, and name resolution failures.        | librdkafka_client_id, application_id, broker_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-disconnection-total, Type : librdkafka-consumer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-disconnection-total</span>        | Number of disconnects (triggered by broker, network, load-balancer, etc.).        | librdkafka_client_id, application_id, broker_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-latency-avg-micros, Type : librdkafka-consumer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-latency-avg-micros</span>        |Broker latency / round-trip time in microseconds.        | librdkafka_client_id, application_id, broker_id  |

##### Topic metrics

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.topic-batch-size-bytes-avg, Type : librdkafka-consumer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">topic-batch-size-bytes-avg</span>        |Batch sizes in bytes average.        | librdkafka_client_id, application_id, topic  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.topic-batch-message-count-avg, Type : librdkafka-consumer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">topic-batch-message-count-avg</span>        |Batch message counts average.        | librdkafka_client_id, application_id, topic  |

##### Partition metrics

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.consumer-lag, Type : librdkafka-consumer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">consumer-lag</span>        | Difference between (hi_offset or ls_offset) - max(app_offset, committed_offset). hi_offset is used when isolation.level=read_uncommitted, otherwise ls_offset.        | librdkafka_client_id, application_id, partition_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.partition-messages-consumed-total, Type : librdkafka-consumer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">partition-messages-consumed-total</span>        | Total number of messages consumed, not including ignored messages (due to offset, etc).        | librdkafka_client_id, application_id, partition_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.partition-bytes-consumed-total, Type : librdkafka-consumer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">partition-bytes-consumed-total</span>        | Total number of bytes received for rxmsgs.       | librdkafka_client_id, application_id, partition_id  |

#### Producer

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.messages-produced-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">messages-produced-total</span>        | Total number of messages transmitted (produced) to Kafka brokers        | librdkafka_client_id, application_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.bytes-produced-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">bytes-produced-total</span>        | Total number of message bytes (including framing, such as per-Message framing and MessageSet/batch framing) transmitted to Kafka brokers        | librdkafka_client_id, application_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.ops-waiting-queue-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">ops-waiting-queue-total</span>        | Number of ops (callbacks, events, etc) waiting in queue for application to serve with rd_kafka_poll()        | librdkafka_client_id, application_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.messages-queue-current-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">messages-queue-current-total</span>        | Current number of messages in producer queues        | librdkafka_client_id, application_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.bytes-queue-current-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">bytes-queue-current-total</span>        | Current total size of messages in producer queues        | librdkafka_client_id, application_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.messages-queue-max, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">messages-queue-max</span>        | Threshold: maximum number of messages allowed allowed on the producer queues        | librdkafka_client_id, application_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.bytes-queue-max, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">bytes-queue-max</span>        | Threshold: maximum total size of messages allowed on the producer queues        | librdkafka_client_id, application_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.request-produced-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">request-produced-total</span>        | Total number of requests sent to Kafka brokers        | librdkafka_client_id, application_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.request-bytes-produced-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">request-bytes-produced-total</span>        | Total number of bytes transmitted to Kafka brokers        | librdkafka_client_id, application_id  |

##### Broker metrics

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-request-awaiting-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-request-awaiting-total</span>        | Number of requests awaiting transmission to broker        | librdkafka_client_id, application_id,broker_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-message-awaiting-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-message-awaiting-total</span>        | Number of messages awaiting transmission to broker        | librdkafka_client_id, application_id,broker_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-request-in-flight-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-request-in-flight-total</span>        | Number of requests in-flight to broker awaiting response        | librdkafka_client_id, application_id,broker_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-message-in-flight-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-message-in-flight-total</span>        | Number of messages in-flight to broker awaiting response        | librdkafka_client_id, application_id,broker_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-request-sent-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-request-sent-total</span>        | Total number of requests sent        | librdkafka_client_id, application_id,broker_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-request-sent-bytes-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-request-sent-bytes-total</span>        | Total number of bytes sent        | librdkafka_client_id, application_id,broker_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-error-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-error-total</span>        | Total number of transmission errors        | librdkafka_client_id, application_id,broker_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-retries-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-retries-total</span>        | Total number of request retries        | librdkafka_client_id, application_id,broker_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-timeout-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-timeout-total</span>        | Total number of requests timed out        | librdkafka_client_id, application_id,broker_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-connection-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-connection-total</span>        | Number of connection attempts, including successful and failed, and name resolution failures.        | librdkafka_client_id, application_id,broker_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-disconnection-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-disconnection-total</span>        | Number of disconnects (triggered by broker, network, load-balancer, etc.).        | librdkafka_client_id, application_id,broker_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-internal-queue-latency-micros, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-internal-queue-latency-micros</span>        | Internal producer queue latency in microseconds.        | librdkafka_client_id, application_id,broker_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-internal-request-queue-latency-micros, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-internal-request-queue-latency-micros</span>        | Internal request queue latency in microseconds. This is the time between a request is enqueued on the transmit (outbuf) queue and the time the request is written to the TCP socket. Additional buffering and latency may be incurred by the TCP stack and network.        | librdkafka_client_id, application_id,broker_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.broker-latency-avg-micros, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">broker-latency-avg-micros</span>        | Broker latency / round-trip time in microseconds.        | librdkafka_client_id, application_id,broker_id  |

##### Topic metrics

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.topic-batch-size-bytes-avg, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">topic-batch-size-bytes-avg</span>        | Batch sizes in bytes average        | librdkafka_client_id, application_id,topic  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.topic-batch-count-avg, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">topic-batch-count-avg
</span>        | Batch message counts average        | librdkafka_client_id, application_id,topic  |

##### Partition metrics

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.partition-messages-produced-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">partition-messages-produced-total</span>        | Total number of messages transmitted (produced)        | librdkafka_client_id, application_id,partition_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.partition-bytes-produced-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">partition-bytes-produced-total</span>        | Total number of bytes transmitted for txmsgs        | librdkafka_client_id, application_id,partition_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.partition-messages-in-flight-total, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">partition-messages-in-flight-total</span>        | Current number of messages in-flight to/from broker        | librdkafka_client_id, application_id,partition_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.partition-next-expected-ack, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">partition-next-expected-ack</span>        | Next expected acked sequence (idempotent producer)        | librdkafka_client_id, application_id,partition_id  |

**Sensor : librdkafka.[LIBRDKAFKA_CLIENT_ID].sensor.partition-last-message-id-acked, Type : librdkafka-producer-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">partition-last-message-id-acked</span>        | Last acked internal message id (idempotent producer)        | librdkafka_client_id, application_id,partition_id  |

### External Thread metrics

All the following metrics have a recording level of `INFO`.

**Sensor : internal.[THREAD_ID].sensor.commit, Type : stream-thread-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">commit-total</span>        | The total number of calls to commit        | thread_id  |
| <span style="color: #06389C; font-weight: bold;">commit-rate</span>        | The average per-second number of calls to commit       | thread_id  |
| <span style="color: #06389C; font-weight: bold;">commit-latency-avg</span>        | The average commit latency       | thread_id  |
| <span style="color: #06389C; font-weight: bold;">commit-latency-max</span>        | The maximum commit latency       | thread_id  |

**Sensor : internal.[THREAD_ID].sensor.poll, Type : stream-thread-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">poll-total</span>        | The total number of calls to poll        | thread_id  |
| <span style="color: #06389C; font-weight: bold;">poll-rate</span>        | The average per-second number of calls to poll       | thread_id  |
| <span style="color: #06389C; font-weight: bold;">poll-latency-avg</span>        | The average poll latency       | thread_id  |
| <span style="color: #06389C; font-weight: bold;">poll-latency-max</span>        | The maximum poll latency       | thread_id  |

**Sensor : internal.[THREAD_ID].sensor.process-rate, Type : stream-thread-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">process-rate-rate</span>        | The average per-second number of calls to process        | thread_id  |
| <span style="color: #06389C; font-weight: bold;">process-rate-total</span>       | The total number of calls to process       | thread_id  |

**Sensor : internal.[THREAD_ID].sensor.process-latency, Type : stream-thread-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">process-latency-avg</span>        | The average process latency        | thread_id  |
| <span style="color: #06389C; font-weight: bold;">process-latency-max</span>       | The maximum process latency       | thread_id  |

### External Task metrics

All the following metrics have a recording level of `DEBUG`.

**Sensor : internal.[THREAD_ID].task.[TASK_ID].sensor.process-latency, Type : stream-task-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">process-latency-avg</span>        | The average latency of calls to process        | thread_id,task_id  |
| <span style="color: #06389C; font-weight: bold;">process-latency-max</span>       | The maximum latency of calls to process        | thread_id,task_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].sensor.process, Type : stream-task-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">process-rate</span>        | The average number of calls to process per second        | thread_id,task_id  |
| <span style="color: #06389C; font-weight: bold;">process-total</span>       | The total number of calls to process        | thread_id,task_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].sensor.dropped-records, Type : stream-task-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">dropped-records-rate</span>        | The average number of dropped records per second        | thread_id,task_id  |
| <span style="color: #06389C; font-weight: bold;">dropped-records-total</span>       | The total number of dropped records        | thread_id,task_id  |

**Sensor : internal.[THREAD_ID].task.[TASK_ID].sensor.active-buffer-count, Type : stream-task-metrics**

| Metric name      | Description | Tags          |
| :---             |    :----:   |          ---: |
| <span style="color: #06389C; font-weight: bold;">active-buffer-count</span>        | The count of buffered records that are polled from consumer and not yet processed for this active task        | thread_id,task_id  |

## Health and status

Streamiz exposes facts, not verdicts. `KafkaStream.GetStatus()` returns a new immutable `KafkaStreamStatus` snapshot : the state of the client, of each stream thread and of the global thread, and the restoration of the state stores. Streamiz does not provide any health check : your application decides what is healthy (see the examples below).

`GetStatus()` can be called from any thread, before `StartAsync` (the stream threads are `Created`), after `Dispose` (a started client is then `NOT_RUNNING` and its stream threads are `Dead`) and from inside the `StateChanged` and `StreamThreadStateChanged` handlers. It never throws and never waits for a handler or for Kafka (everything is read from memory); the locks it takes are held for a few instructions (a state transition logs one line under them). The snapshot is not atomic : the client state, each thread and the restorations are captured a few microseconds apart.

### Reading the status

```csharp
using System;
using System.Linq;
using Streamiz.Kafka.Net;

var stream = new KafkaStream(topology, config);
await stream.StartAsync();

KafkaStreamStatus status = stream.GetStatus();
Console.WriteLine($"Client {status.State}, stream threads {status.AliveStreamThreads}/{status.ExpectedStreamThreads}, stores restored : {status.AreStoresRestored}");

foreach (StreamThreadStatus thread in status.StreamThreads)
    Console.WriteLine($"{thread.Name} : {thread.State}, last state change {thread.SinceLastStateChange} ago, last poll {thread.SinceLastPoll} ago, last commit {thread.SinceLastCommit} ago");

foreach (RestorationInfo restoration in status.Restorations.Where(r => r.Status == RestorationStatus.Restoring))
    Console.WriteLine($"{restoration.StoreName} {restoration.TopicPartition} : {restoration.RemainingRecords} records left");
```

### Status reference

Durations are measured on a monotonic clock and are never negative. Collections are never `null` and never modified after the snapshot is taken.

**`KafkaStreamStatus`**, returned by `GetStatus()`

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `State` | `KafkaStream.State` | State of the client, the one notified by `StateChanged`. |
| `StreamThreads` | `IReadOnlyList<StreamThreadStatus>` | Status of each stream thread. |
| `GlobalThread` | `GlobalStreamThreadStatus` | Status of the global stream thread, `null` if the topology has no global store. |
| `ExpectedStreamThreads` | `int` | Number of stream threads of the client (`NumStreamThreads`), `0` if the topology has no sub-topology. |
| `AliveStreamThreads` | `int` | Number of stream threads that are neither `Dead` nor `PendingShutdown`. |
| `Restorations` | `IReadOnlyList<RestorationInfo>` | Restorations of the state stores, including the global stores. |
| `AreStoresRestored` | `bool` | `true` if no restoration is `NotStarted`, `Restoring` or `Failed`. |

**`StreamThreadStatus`**, one per item of `StreamThreads`

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `Name` | `string` | Name of the stream thread. |
| `State` | `StreamThreadState` | State of the stream thread. |
| `SinceLastStateChange` | `TimeSpan` | Time since the last state change, or since the creation of the thread. A repeated rebalance state (`PartitionsRevoked` after `PartitionsRevoked`, `PartitionsAssigned` after `PartitionsAssigned`) restarts it too. |
| `SinceLastPoll` | `TimeSpan?` | Time since the start of the last poll of the main consumer, `null` if the thread never polled. |
| `SinceLastCommit` | `TimeSpan` | Time since the last commit round that completed, or since the creation of the thread. A round skipped because of a rebalance does not count, a round counts even if no task had anything to commit. |

**`GlobalStreamThreadStatus`**, `GlobalThread`

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `Name` | `string` | Name of the global stream thread. |
| `State` | `GlobalStreamThreadState` | State of the global stream thread. |
| `SinceLastStateChange` | `TimeSpan` | Time since the last state change, or since the creation of the thread. |

**`RestorationInfo`**, one per state store partition in `Restorations`

| Property | Type | Meaning |
| :--- | :--- | :--- |
| `StoreName` | `string` | Name of the state store. |
| `TopicPartition` | `Confluent.Kafka.TopicPartition` | Partition of the changelog topic being restored (for a global store, partition of its source topic). |
| `ThreadName` | `string` | Name of the stream thread that owns the restoration (the global stream thread for a global store). |
| `Status` | `RestorationStatus` | Status of the restoration. |
| `CurrentOffset` | `long?` | Last restored offset (inclusive), `null` if not known yet. |
| `EndOffset` | `long?` | End offset of the restoration, i.e. the high watermark of the partition (exclusive), `null` if not known yet. |
| `RemainingRecords` | `long?` | Upper bound of the number of records left to restore. |
| `SinceLastProgress` | `TimeSpan` | Time since the last change of the entry (registration, start, batch, end, failure or cancellation). A high value while `Restoring` reveals a stalled restoration. |

**`StreamThreadState`**

| Value | Meaning |
| :--- | :--- |
| `Created` | The thread is created but not started yet. |
| `Starting` | The thread is starting and has not received its first partitions assignment yet. |
| `PartitionsRevoked` | The partitions of the thread were revoked, a rebalance is in progress. |
| `PartitionsAssigned` | Partitions are assigned to the thread, which restores its state stores before it starts processing. |
| `Running` | The thread is processing records. |
| `PendingShutdown` | The thread is shutting down, it is not counted as alive. |
| `Dead` | The thread is stopped, it is not counted as alive. |

**`GlobalStreamThreadState`**

| Value | Meaning |
| :--- | :--- |
| `Created` | The thread does not consume its global topics yet : its global stores are initialized and restored in this state. |
| `Running` | The thread consumes its global topics and keeps its global stores up to date. |
| `PendingShutdown` | The thread is shutting down. |
| `Dead` | The thread is stopped. The client is then `ERROR`, unless it was closed. |

**`RestorationStatus`**

| Value | Meaning |
| :--- | :--- |
| `NotStarted` | The restoration is registered but not started yet. |
| `Restoring` | The state store is being restored from its changelog topic. |
| `Restored` | The restoration is complete. The entry disappears when the partition is unregistered. |
| `Failed` | The restoration was interrupted by an error that stopped its thread, or the restoration of a global store failed. The entry stays visible until the partition is registered again. |
| `Cancelled` | The partition was revoked or the thread was closed before the end of the restoration : nothing is left to restore for this thread. The entry stays visible until the partition is registered again. |

### Semantics

- `AliveStreamThreads` counts the stream threads that are neither `Dead` nor `PendingShutdown` (so `Created` and `Starting` threads count as alive). `ExpectedStreamThreads` is the number of stream threads of this client : `0` when the topology only has global tables. `GlobalThread` is `null` when the topology has no global store.
- One dead stream thread among several does not put the client in the `ERROR` state. The client goes to `ERROR` when all the stream threads are dead (or shutting down after a failure), when the global stream thread dies, or when `StartAsync` cannot create the internal topics. To detect a lost thread, compare `AliveStreamThreads` with `ExpectedStreamThreads`.
- `AreStoresRestored` is `false` as soon as one restoration is `NotStarted`, `Restoring` or `Failed`. A `Cancelled` restoration (partition revoked or thread closed : nothing is left to restore) does not block it. It is `true` as long as no restoration blocks it, so also before any restoration is registered (stateless topology, client not started yet, before the first assignment) and between the restoration of two global stores (the next one is not registered yet) : a readiness rule must also test `State`.
- `RemainingRecords` is an upper bound : `0` if the restoration is `Restored`, `null` if `EndOffset` is unknown, `max(EndOffset - 1 - (CurrentOffset ?? -1), 0)` otherwise. The offsets between `CurrentOffset` and `EndOffset` can hold no record (log compaction, transaction markers).
- `SinceLastPoll` is `null` until the thread has started its first poll of the main consumer. A thread that is `Created` or `Starting` can still show `null`, so a health rule must not read this `null` as a stall. It also keeps growing while a thread restores a state store or while a rebalance is in progress, because the main consumer is not polled then : to detect a stalled restoration, use `RestorationInfo.SinceLastProgress`, not `SinceLastPoll`.
- `Failed` appears only when an error stops the stream thread that owns an unfinished restoration (a normal close gives `Cancelled`), or when the restoration of a global store fails. It stays visible until that partition is registered again (next assignment) : for a global store, for the lifetime of the client.
- Each restoration carries the name of the thread that owns it (`ThreadName`) : the stream thread, or the global stream thread for a global store.

### Being notified of thread state changes

`KafkaStream.StreamThreadStateChanged` is raised each time a stream thread changes its state, so you do not have to poll `GetStatus()`. A handler is a `StreamThreadStateListener(string threadName, StreamThreadState oldState, StreamThreadState newState)` :

```csharp
stream.StreamThreadStateChanged += (threadName, oldState, newState) =>
    logger.LogInformation("Stream thread {ThreadName} : {OldState} -> {NewState}", threadName, oldState, newState);
```

- It is raised for the stream threads only : the global stream thread is not covered (its death puts the client in the `ERROR` state, see `StateChanged`), nor is the external stream thread.
- Handlers run synchronously on the thread that changes the state (usually the stream thread itself), so they must be short : a blocking handler blocks that thread. An exception thrown by a handler is logged and swallowed : it does not affect the thread or the client, and the other handlers are still called for that transition.
- When a transition also changes the state of the client, the client `StateChanged` is raised first, so `GetStatus()` called from the handler already sees the new client state. Unlike the handlers of `StreamThreadStateChanged`, an exception thrown by a `StateChanged` handler is not swallowed : it propagates to the thread that changes the state, and `StreamThreadStateChanged` is then not raised for that transition.
- The ordering is best-effort if two transitions of a thread ever overlap : an intermediate transition can then be reported with a more recent new state (today the transitions of a thread are sequential).

### Health checks with ASP.NET Core

Two `IHealthCheck` implementations over a `KafkaStream` injected by the dependency injection container. The rules are examples : adapt them to your application. Liveness : the client is not in the `ERROR` state, every expected stream thread is alive, no restoration is `Failed` and no restoration is stalled (`Restoring` without progress for longer than a threshold). Readiness : the client is `RUNNING` and its stores are restored.

```csharp
using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Streamiz.Kafka.Net;

public class StreamizLivenessCheck : IHealthCheck
{
    private static readonly TimeSpan StalledRestorationThreshold = TimeSpan.FromMinutes(5);
    private readonly KafkaStream stream;

    public StreamizLivenessCheck(KafkaStream stream) => this.stream = stream;

    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var status = stream.GetStatus();
        var failed = status.Restorations
            .Where(r => r.Status == RestorationStatus.Failed)
            .Select(r => $"{r.StoreName}/{r.TopicPartition}")
            .ToList();
        var stalled = status.Restorations
            .Where(r => r.Status == RestorationStatus.Restoring && r.SinceLastProgress > StalledRestorationThreshold)
            .Select(r => $"{r.StoreName}/{r.TopicPartition}")
            .ToList();

        var healthy = status.State != KafkaStream.State.ERROR
                      && status.AliveStreamThreads == status.ExpectedStreamThreads
                      && failed.Count == 0
                      && stalled.Count == 0;

        return Task.FromResult(healthy
            ? HealthCheckResult.Healthy()
            : HealthCheckResult.Unhealthy(
                $"State {status.State}, alive stream threads {status.AliveStreamThreads}/{status.ExpectedStreamThreads}, failed restorations [{string.Join(", ", failed)}], stalled restorations [{string.Join(", ", stalled)}]"));
    }
}

public class StreamizReadinessCheck : IHealthCheck
{
    private readonly KafkaStream stream;

    public StreamizReadinessCheck(KafkaStream stream) => this.stream = stream;

    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        var status = stream.GetStatus();
        var ready = status.State == KafkaStream.State.RUNNING && status.AreStoresRestored;

        return Task.FromResult(ready
            ? HealthCheckResult.Healthy()
            : HealthCheckResult.Unhealthy($"State {status.State}, stores restored : {status.AreStoresRestored}"));
    }
}
```

Register the `KafkaStream` and the checks, tag each check and map one endpoint per tag :

```csharp
using Microsoft.AspNetCore.Diagnostics.HealthChecks;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSingleton(kafkaStream); // your KafkaStream, started with StartAsync
builder.Services.AddHealthChecks()
    .AddCheck<StreamizLivenessCheck>("streamiz-liveness", tags: new[] { "live" })
    .AddCheck<StreamizReadinessCheck>("streamiz-readiness", tags: new[] { "ready" });

var app = builder.Build();

app.MapHealthChecks("/health/live", new HealthCheckOptions { Predicate = check => check.Tags.Contains("live") });
app.MapHealthChecks("/health/ready", new HealthCheckOptions { Predicate = check => check.Tags.Contains("ready") });

app.Run();
```

The liveness check does not fail during a rebalance or a long restoration that makes progress (the client is `REBALANCING` and a stream thread is `PartitionsAssigned`, but no thread is dead, no restoration failed and each batch restored resets `SinceLastProgress`), so an orchestrator does not kill a pod that is restoring its state stores. It fails if a restoration makes no progress for longer than the threshold (broker unreachable, stuck consumer) : choose a threshold well above the restore consumer timeouts. The readiness check fails while the client is rebalancing, starting or restoring. While the client is being closed, its stream threads stop being alive and the liveness check reports `Unhealthy` : this is expected.

### Known limitations

- If a global store fails to initialize (the exception is thrown by `StartAsync`), or if the flush of the global stores fails at shutdown, the rows of the global stores can be stale : stores that were restored stay `Restored`, so `AreStoresRestored` can be `true` although the global stream thread never started or is stopped. Always evaluate `State` (and `GlobalThread.State`) first, as the readiness check above does with `RUNNING`.
- `GetStatus()` during a rebalance is safe (it does not wait for the rebalance) but reflects the state at that instant : the restoration of a partition being revoked is still listed `Restoring` or `NotStarted` until its task is closed, and `Cancelled` a moment later.

## Distributed tracing

Streamiz emits [`System.Diagnostics.Activity`](https://learn.microsoft.com/dotnet/core/diagnostics/distributed-tracing) spans through an `ActivitySource` named `Streamiz.Kafka.Net` (`StreamizInstrumentation.ActivitySourceName`). Tracing is opt-in : as long as no listener is subscribed to this source, nothing is created and record headers are forwarded untouched.

When a listener (OpenTelemetry, or any `ActivityListener`) is subscribed, Streamiz creates :

| Span | Kind | Parent | Description |
| :--- | :--: | :--- | :--- |
| `process {topic}` | `Consumer` | W3C `traceparent` / `tracestate` headers of the consumed record (if any) | One span per consumed record (source and repartition topics, async processors request/response topics), covering the whole sub-topology from deserialization to the sinks. `Activity.Current` is available in every processor. |
| `send {topic}` | `Producer` | The current `process` span | One span per record produced by a sink (`To(...)`, repartition topics). Its W3C context replaces the `traceparent` / `tracestate` headers of the produced record, so the next hop continues the trace. |

Spans follow the OpenTelemetry messaging semantic conventions : `messaging.system` (`kafka`), `messaging.operation.name`, `messaging.operation.type`, `messaging.destination.name`, `messaging.destination.partition.id`, `messaging.kafka.offset`, `messaging.consumer.group.name` (application id), `messaging.kafka.message.tombstone`, plus `streamiz.task.id`. Processing exceptions set the span status to `Error` with an `exception` event.

With OpenTelemetry, install the `Streamiz.Kafka.Net.Metrics.OpenTelemetry` package and register the instrumentation :

```csharp
using OpenTelemetry;
using OpenTelemetry.Trace;
using Streamiz.Kafka.Net.Metrics.OpenTelemetry;

using var tracerProvider = Sdk.CreateTracerProviderBuilder()
    .AddStreamizInstrumentation() // equivalent to .AddSource("Streamiz.Kafka.Net")
    .AddOtlpExporter()
    .Build();
```

or with the hosting extensions : `services.AddOpenTelemetry().WithTracing(t => t.AddStreamizInstrumentation().AddOtlpExporter());`.

Without OpenTelemetry, any `ActivityListener` subscribed to `StreamizInstrumentation.ActivitySourceName` works as well.
