package com.pipeline;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.pipeline.model.TransactionEvent;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

import java.time.Duration;

public class StreamingPipelineJob {
    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setTopics("amazon-orders")
                .setGroupId("flink-pipeline-group")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<String> kafkaStream = env.fromSource(
                kafkaSource, 
                WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(5)), 
                "KafkaSource"
                );

        ObjectMapper objectMapper = new ObjectMapper();
        DataStream<Tuple2<String, Integer>> parsedStream = kafkaStream.map(new MapFunction<String, Tuple2<String, Integer>>() {
            @Override
            public Tuple2<String, Integer> map(String value) throws Exception {
                TransactionEvent event = objectMapper.readValue(value, TransactionEvent.class);
                return new Tuple2<>(event.productId, event.quantity);
            }
        }).returns(Types.TUPLE(Types.STRING, Types.INT));

        DataStream<Tuple2<String, Integer>> aggregatedStream = parsedStream
                .keyBy(value -> value.f0)
                .window(TumblingProcessingTimeWindows.of(Time.seconds(10)))
                .sum(1);

        aggregatedStream.print().name("ConsoleSink");

        env.execute("Amazon-Prime-Day-RealTime-Inventory-Pipeline");
    }
}
