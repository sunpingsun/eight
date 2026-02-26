package com.example.task

import java.util.Properties
import java.text.SimpleDateFormat
import java.util.Date
import java.sql.PreparedStatement
import org.apache.flink.api.common.serialization.SimpleStringSchema
import org.apache.flink.streaming.api.scala._
import org.apache.flink.streaming.connectors.kafka.FlinkKafkaConsumer
import org.apache.flink.connector.jdbc.JdbcSink
import org.apache.flink.connector.jdbc.JdbcExecutionOptions
import org.apache.flink.connector.jdbc.JdbcConnectionOptions
import org.apache.flink.connector.jdbc.JdbcStatementBuilder
import org.apache.flink.streaming.api.functions.KeyedProcessFunction
import org.apache.flink.util.Collector
import org.apache.flink.api.common.state.{ValueState, ValueStateDescriptor}
import com.alibaba.fastjson.JSON

// Define OutputRecord outside object to ensure visibility if needed, or inside
case class OutputRecord(
    change_machine_id: Int,
    last_machine_state: String,
    total_change_torun: Int,
    in_time: String
)

object Task3_StateChangeStats {
  def main(args: Array[String]): Unit = {
    val env = StreamExecutionEnvironment.getExecutionEnvironment
    env.setParallelism(1)

    val properties = new Properties()
    properties.setProperty("bootstrap.servers", "192.168.12.41:9092")
    properties.setProperty("group.id", "task3-group")
    properties.setProperty("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer")
    properties.setProperty("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer")
    properties.setProperty("auto.offset.reset", "latest")

    val stream = env.addSource(new FlinkKafkaConsumer[String]("ChangeRecord", new SimpleStringSchema(), properties))

    val processedStream = stream
      .map(json => {
        try {
          val jsonObj = JSON.parseObject(json)
          val id = jsonObj.getInteger("change_machine_id")
          val lastState = jsonObj.getString("last_machine_state")
          // Check typical keys for current state
          var currentState = jsonObj.getString("current_machine_state")
          if (currentState == null) currentState = jsonObj.getString("machine_state")

          ChangeRecord(id, lastState, currentState, "", "")
        } catch {
          case e: Exception => null
        }
      })
      .filter(_ != null)
      .filter(record => record.current_machine_state != null && record.last_machine_state != null)
      .filter(record => {
        val isRun = record.current_machine_state.equalsIgnoreCase("Run") || record.current_machine_state.equals("运行")
        val wasNotRun = !record.last_machine_state.equalsIgnoreCase("Run") && !record.last_machine_state.equals("运行")
        isRun && wasNotRun
      })
      .keyBy(_.change_machine_id)
      .process(new StateChangeFunction())

    val sinkSql = "INSERT INTO change_state_other_to_run_agg (change_machine_id, last_machine_state, total_change_torun, in_time) VALUES (?, ?, ?, ?) ON DUPLICATE KEY UPDATE last_machine_state=VALUES(last_machine_state), total_change_torun=VALUES(total_change_torun), in_time=VALUES(in_time)"

    processedStream.addSink(
      JdbcSink.sink(
        sinkSql,
        new JdbcStatementBuilder[OutputRecord] {
            override def accept(statement: PreparedStatement, record: OutputRecord): Unit = {
                statement.setInt(1, record.change_machine_id)
                statement.setString(2, record.last_machine_state)
                statement.setInt(3, record.total_change_torun)
                statement.setString(4, record.in_time)
            }
        },
        JdbcExecutionOptions.builder()
          .withBatchSize(1)
          .build(),
        new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
          .withUrl("jdbc:mysql://192.168.12.41:3306/shtd_industry?useSSL=false&characterEncoding=utf8")
          .withDriverName("com.mysql.jdbc.Driver")
          .withUsername("root")
          .withPassword("123456")
          .build()
      )
    )

    env.execute("Task 3: State Change Statistics")
  }

  class StateChangeFunction extends KeyedProcessFunction[Int, ChangeRecord, OutputRecord] {
    lazy val countState: ValueState[Int] = getRuntimeContext.getState(
      new ValueStateDescriptor[Int]("countState", classOf[Int])
    )

    override def processElement(
      value: ChangeRecord,
      ctx: KeyedProcessFunction[Int, ChangeRecord, OutputRecord]#Context,
      out: Collector[OutputRecord]
    ): Unit = {
      val currentCount = countState.value()
      val newCount = currentCount + 1
      countState.update(newCount)

      val dateFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
      val inTime = dateFormat.format(new Date())

      out.collect(OutputRecord(
        value.change_machine_id,
        value.last_machine_state,
        newCount,
        inTime
      ))
    }
  }
}
