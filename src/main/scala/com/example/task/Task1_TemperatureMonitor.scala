package com.example.task

import java.util.Properties
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.util.Collector
import org.apache.flink.api.common.state.{ValueState, ValueStateDescriptor}
import org.apache.flink.streaming.api.functions.sink.SinkFunction
import org.apache.flink.configuration.Configuration
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction
import redis.clients.jedis.Jedis
import com.alibaba.fastjson.JSON
import java.text.SimpleDateFormat
import java.util.Date

object Task1_TemperatureMonitor {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1) // Usually good for testing, or set via config

    val properties = new Properties()
    properties.setProperty("bootstrap.servers", "192.168.12.41:9092")
    properties.setProperty("group.id", "task1-group")
    properties.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer")
    properties.setProperty("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer")
    properties.setProperty("auto.offset.reset", "latest")

    val stream = env.addSource(new FlinkKafkaConsumer[String]("EnvironmentData", new SimpleStringSchema(), properties))

    val processedStream = stream
      .map(json => {
        try {
          val jsonObj = JSON.parseObject(json)
          val id = jsonObj.getInteger("id")
          val temp = jsonObj.getDouble("temperature")
          // Timestamp might be string or long, prompt example uses string format in output,
          // but input might be different. Assuming generic handling or current processing time for output.
          // Well trust the "id" and "temperature" fields exist.
          EnvironmentData(id, temp, "")
        } catch {
          case e: Exception => null
        }
      })
      .filter(_ != null)
      .keyBy(_.id)
      .process(new TempMonitorFunction())

    processedStream.addSink(new RedisSink())

    env.execute("Task 1: Temperature Monitor")
  }

  class TempMonitorFunction extends KeyedProcessFunction[Int, EnvironmentData, (String, String)] {
    // State to hold the timer timestamp
    lazy val timerState: ValueState[Long] = getRuntimeContext.getState(
      new ValueStateDescriptor[Long]("timerState", classOf[Long])
    )
    // State to track if we have already warned for the current breach
    lazy val warnedState: ValueState[Boolean] = getRuntimeContext.getState(
      new ValueStateDescriptor[Boolean]("warnedState", classOf[Boolean])
    )

    override def processElement(
      value: EnvironmentData,
      ctx: KeyedProcessFunction[Int, EnvironmentData, (String, String)]#Context,
      out: Collector[(String, String)]
    ): Unit = {
      val timerTs = timerState.value()
      val warned = warnedState.value()

      if (value.temperature > 38.0) {
        // High temperature
        if (timerTs == 0 && !warned) {
          // Start timer if not running and not already warned
          // Processing Time: 3 minutes = 180000 ms
          val ts = ctx.timerService().currentProcessingTime() + 180000 // 3 * 60 * 1000
          ctx.timerService().registerProcessingTimeTimer(ts)
          timerState.update(ts)
        }
      } else {
        // Temperature normal
        if (timerTs > 0) {
          ctx.timerService().deleteProcessingTimeTimer(timerTs)
          timerState.clear()
        }
        if (warned) {
          warnedState.clear()
        }
      }
    }

    override def onTimer(
      timestamp: Long,
      ctx: KeyedProcessFunction[Int, EnvironmentData, (String, String)]#OnTimerContext,
      out: Collector[(String, String)]
    ): Unit = {
      // Timer fired => 3 minutes of continuous high temp
      timerState.clear()
      warnedState.update(true)

      val deviceId = ctx.getCurrentKey
      val dateFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
      val timeStr = dateFormat.format(new Date()) // Use current time as warning generation time

      // Output Format: Key=deviceId, Value="deviceId-time, msg"
      // Example: 114-2022-01-01 14:12:19，设备114连续三分钟温度高于38度请及时处理！
      val msg = s"设备${deviceId}连续三分钟温度高于38度请及时处理！"
      val resultValue = s"${deviceId}-${timeStr}，${msg}"

      // Emit (Field, Value) for Redis Hash
      out.collect((deviceId.toString, resultValue))
    }
  }

  class RedisSink extends RichSinkFunction[(String, String)] {
    var jedis: Jedis = _

    override def open(parameters: Configuration): Unit = {
      // Connecting to the server IP as per requirements
      jedis = new Jedis("192.168.12.41", 6379)
      // If password is required: jedis.auth("password")
    }

    override def invoke(value: (String, String), context: SinkFunction.Context): Unit = {
      // HSET key field value
      // Key: env_temperature_monitor
      // Field: value._1 (deviceId)
      // Value: value._2 (full message)
      try {
        jedis.hset("env_temperature_monitor", value._1, value._2)
      } catch {
        case e: Exception => e.printStackTrace()
      }
    }

    override def close(): Unit = {
      if (jedis != null) {
        jedis.close()
      }
    }
  }
}
