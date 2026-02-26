# Project Guide

## Compilation
To compile the project and generate the fat jar:
```bash
mvn clean package
```
This will create `target/flink-task-1.0-SNAPSHOT.jar`.

## Flume Setup (Task 1)

### Subtask 1.1: Log Collection to Kafka
Start the Flume agent using the Kafka configuration:
```bash
flume-ng agent -n a1 -c conf -f flume/flume-kafka.conf -Dflume.root.logger=INFO,console
```
This will monitor `/data_log/change_record.*`, `/data_log/produce_record.*`, and `/data_log/environment_data.*`, sending events to Kafka topics `ChangeRecord`, `ProduceRecord`, and `EnvironmentData`.

### Subtask 1.2: HDFS Backup
Start the Flume agent using the HDFS configuration:
```bash
flume-ng agent -n a1 -c conf -f flume/flume-hdfs.conf -Dflume.root.logger=INFO,console
```
This will backup logs to `/user/test/flumebackup/%{topic}/%Y-%m-%d`.

## Flink Jobs (Task 2)

### Task 2.1: Temperature Monitor (Job 1)
Monitor temperature > 38°C for 3 continuous minutes. Output to Redis hash `env_temperature_monitor`.

**Run Command:**
```bash
flink run -c com.example.task.Task1_TemperatureMonitor target/flink-task-1.0-SNAPSHOT.jar
```

**Logic:**
- Consumes from Kafka `EnvironmentData`.
- Uses KeyedProcessFunction with processing time timers.
- Writes to Redis `env_temperature_monitor` hash.
- Field: Device ID. Value: `ID-Time, Warning Message`.

### Task 2.2: Warning Statistics (Job 2)
Output device with most warnings in last 3 minutes every 1 minute. Output to Redis hash `warning_last3min_everymin_out`.

**Run Command:**
```bash
flink run -c com.example.task.Task2_WarningStats target/flink-task-1.0-SNAPSHOT.jar
```

**Logic:**
- Consumes from Kafka `ChangeRecord`.
- Uses Sliding Window (3m size, 1m slide).
- Aggregates counts per device globally.
- Writes to Redis `warning_last3min_everymin_out` hash.
- Field: Window End Time. Value: `Time, DeviceID`.

### Task 2.3: State Change Statistics (Job 3)
Count transitions from "Other" to "Run" state. Output to MySQL table `change_state_other_to_run_agg`.

**Run Command:**
```bash
flink run -c com.example.task.Task3_StateChangeStats target/flink-task-1.0-SNAPSHOT.jar
```

**Logic:**
- Consumes from Kafka `ChangeRecord`.
- Tracks state transitions using KeyedProcessFunction.
- Writes via JDBC Sink to MySQL using `ON DUPLICATE KEY UPDATE`.

## Environment Assumptions
- **Kafka**: 192.168.12.41:9092
- **Redis**: 192.168.12.41:6379
- **MySQL**: 192.168.12.41:3306 (Database: `shtd_industry`, User: `root`, Pass: `123456`)
- **Flume Source**: `/data_log`
- **HDFS**: Default configuration (implied via flume env).
