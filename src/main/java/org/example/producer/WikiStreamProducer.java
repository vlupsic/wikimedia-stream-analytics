package org.example.producer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import okhttp3.sse.EventSource;
import okhttp3.sse.EventSourceListener;
import okhttp3.sse.EventSources;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

public class WikiStreamProducer {

    private static final Logger log = LoggerFactory.getLogger(WikiStreamProducer.class);

    private static String env(String key, String fallback) {
        String value = System.getenv(key);
        return value == null || value.isBlank() ? fallback : value;
    }

    public static void main(String[] args) {
        String brokers = env("BOOTSTRAP", "localhost:9092");
        String topic = env("TOPIC", "wiki-recentchanges");
        String streamUrl = env("STREAM_URL", "https://stream.wikimedia.org/v2/stream/recentchange");

        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, brokers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.LINGER_MS_CONFIG, 50);
        props.put(ProducerConfig.ACKS_CONFIG, "1");

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);
        ObjectMapper mapper = new ObjectMapper();
        AtomicLong sent = new AtomicLong();

        OkHttpClient http = new OkHttpClient.Builder()
                .readTimeout(0, TimeUnit.MILLISECONDS)
                .build();
        Request request = new Request.Builder()
                .url(streamUrl)
                .header("User-Agent", "veliki-podaci-projekat/1.0 (student project)")
                .build();

        CountDownLatch latch = new CountDownLatch(1);
        EventSource.Factory factory = EventSources.createFactory(http);

        EventSourceListener listener = new EventSourceListener() {
            @Override
            public void onEvent(EventSource eventSource, String id, String type, String data) {
                try {
                    JsonNode node = mapper.readTree(data);
                    String wiki = node.path("wiki").asText("unknown");
                    producer.send(new ProducerRecord<>(topic, wiki, data));
                    long total = sent.incrementAndGet();
                    if (total % 200 == 0) {
                        log.info("forwarded {} events to {}", total, topic);
                    }
                } catch (Exception e) {
                    log.warn("skipping malformed event: {}", e.getMessage());
                }
            }

            @Override
            public void onClosed(EventSource eventSource) {
                log.warn("stream closed, reconnecting shortly");
                reconnect(factory, request, this);
            }

            @Override
            public void onFailure(EventSource eventSource, Throwable t, Response response) {
                log.warn("stream failed ({}), reconnecting shortly", t == null ? "?" : t.getMessage());
                reconnect(factory, request, this);
            }
        };

        factory.newEventSource(request, listener);
        log.info("listening to {} -> topic {}", streamUrl, topic);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            producer.flush();
            producer.close();
            latch.countDown();
        }));

        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static void reconnect(EventSource.Factory factory, Request request, EventSourceListener listener) {
        try {
            Thread.sleep(3000);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }
        factory.newEventSource(request, listener);
    }
}
