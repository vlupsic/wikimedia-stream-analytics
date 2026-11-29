package org.example.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.example.wiki.EditRow;
import org.example.wiki.RecentChangeParser;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class EditCsvConsumer {

    private static final Logger log = LoggerFactory.getLogger(EditCsvConsumer.class);

    private static String env(String key, String fallback) {
        String value = System.getenv(key);
        return value == null || value.isBlank() ? fallback : value;
    }

    public static void main(String[] args) throws IOException {
        String brokers = env("BOOTSTRAP", "localhost:9092");
        String topic = env("TOPIC", "wiki-recentchanges");
        Path outDir = Paths.get(env("OUT_DIR", "data"));
        int rollEvery = Integer.parseInt(env("ROLL_EVERY", "2000"));
        Files.createDirectories(outDir);

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "wiki-csv-writer");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(topic));
        ObjectMapper mapper = new ObjectMapper();

        long totalRows = 0;
        int rowsInChunk = 0;
        BufferedWriter writer = openChunk(outDir);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> consumer.wakeup()));

        try {
            while (true) {
                ConsumerRecords<String, String> batch = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : batch) {
                    JsonNode node;
                    try {
                        node = mapper.readTree(record.value());
                    } catch (Exception e) {
                        continue;
                    }
                    EditRow row = RecentChangeParser.parse(node);
                    writer.write(row.toCsv());
                    writer.newLine();
                    totalRows++;
                    rowsInChunk++;

                    if (rowsInChunk >= rollEvery) {
                        writer.flush();
                        writer.close();
                        writer = openChunk(outDir);
                        rowsInChunk = 0;
                        log.info("rolled to a new csv file, {} rows so far", totalRows);
                    }
                }
                writer.flush();
            }
        } catch (WakeupException e) {
            log.info("shutdown requested");
        } finally {
            writer.flush();
            writer.close();
            consumer.close();
            log.info("wrote {} rows in total", totalRows);
        }
    }

    private static BufferedWriter openChunk(Path outDir) throws IOException {
        String name = "wiki_edits_" + System.currentTimeMillis() + ".csv";
        BufferedWriter writer = Files.newBufferedWriter(outDir.resolve(name), StandardCharsets.UTF_8);
        writer.write(EditRow.header());
        writer.newLine();
        return writer;
    }
}
