package com.example.task

import java.util.Properties
import java.text.SimpleDateFormat
import java.util.Date
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer
import org.apache.flink.streaming.api.windowing.assigners.SlidingProcessingTimeWindows
import org.apache.flink.streaming.api.windowing.time.Time
import org.apache.flink.streaming.api.windowing.windows.TimeWindow
import org.apache.flink.streaming.api.scala.function.ProcessAllWindowFunction
import org.apache.flink.util.Collector
import org.apache.flink.streaming.api.functions.sink.SinkFunction
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction
import org.apache.flink.configuration.Configuration
import redis.clients.jedis.Jedis
import com.alibaba.fastjson.JSON

object Task2_WarningStats {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val properties = new Properties()
    properties.setProperty("bootstrap.servers", "192.168.12.41:9092")
    properties.setProperty("group.id", "task2-group")
    properties.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer")
    properties.setProperty("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer")
    properties.setProperty("auto.offset.reset", "latest")

    val stream = env.addSource(new FlinkKafkaConsumer[String]("ChangeRecord", new SimpleStringSchema(), properties))

    val processedStream = stream
      .map(json => {
        try {
          val jsonObj = JSON.parseObject(json)
          val id = jsonObj.getInteger("change_machine_id")
          // We assume every record is a "warning" or relevant event to count
          ChangeRecord(id, "", "", "", "")
        } catch {
          case e: Exception => null
        }
      })
      .filter(_ != null)
      .windowAll(SlidingProcessingTimeWindows.of(Time.minutes(3), Time.minutes(1)))
      .process(new WarningCountFunction())

    processedStream.addSink(new RedisSink())

    env.execute("Task 2: Warning Statistics")
  }

  class WarningCountFunction extends ProcessAllWindowFunction[ChangeRecord, (String, String), TimeWindow] {
    override def process(
      context: Context,
      elements: Iterable[ChangeRecord],
      out: Collector[(String, String)]
    ): Unit = {
      // Aggregate counts per device
      val counts = scala.collection.mutable.Map[Int, Int]()
      elements.foreach { record =>
        counts(record.change_machine_id) = counts.getOrElse(record.change_machine_id, 0) + 1
      }

      if (counts.nonEmpty) {
        // Find device with max count
        val (maxDeviceId, maxCount) = counts.maxBy(_._2)

        val dateFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
        val windowEndStr = dateFormat.format(new Date(context.window.getEnd))

        // Key: warning_last3min_everymin_out
        // Field: windowEndStr
        // Value: "windowEndStr, deviceId"
        val resultValue = s"${windowEndStr},${maxDeviceId}"

        out.collect((windowEndStr, resultValue))
      }
    }
  }

  class RedisSink extends RichSinkFunction[(String, String)] {
    var jedis: Jedis = _

    override def open(parameters: Configuration): Unit = {
      jedis = new Jedis("192.168.12.41", 6379)
    }

    override def invoke(value: (String, String), context: SinkFunction.Context): Unit = {
      try {
        jedis.hset("warning_last3min_everymin_out", value._1, value._2)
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
