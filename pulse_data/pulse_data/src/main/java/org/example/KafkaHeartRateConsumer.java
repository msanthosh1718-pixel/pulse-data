package org.example;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.json.JSONObject;

import java.time.*;
import java.time.format.DateTimeParseException;
import java.util.Collections;
import java.util.Properties;

public class KafkaHeartRateConsumer implements Runnable {
    private final CEP4HFPEngine cepEngine;
    private final KafkaConsumer<String, String> consumer;

    public KafkaHeartRateConsumer(String bootstrapServers, CEP4HFPEngine cepEngine) {
        this.cepEngine = cepEngine;

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "pulse-data-consumer-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");

        consumer = new KafkaConsumer<>(props);
        consumer.subscribe(Collections.singletonList("sensor.raw"));
    }

    @Override
    public void run() {
        System.out.println("✅ KafkaHeartRateConsumer started — listening to 'pulse-data'");

        while (true) {
            ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
            for (ConsumerRecord<String, String> record : records) {
                try {
                    String payload = record.value();
                    JSONObject json = new JSONObject(payload);

                    // Extract BPM value (number or string)
                    double bpm;
                    if (json.has("value")) {
                        bpm = json.getDouble("value");
                    } else if (json.has("bpm")) {
                        bpm = json.getDouble("bpm");
                    } else {
                        throw new IllegalArgumentException("No numeric 'value' or 'bpm' field in JSON");
                    }

                    // Extract patient ID (default if missing)
                    String patientId = json.optString("patientId", "patient-1");

                    // Extract timestamp from JSON (robust parser)
                    long ts = System.currentTimeMillis();
                    if (json.has("timestamp")) {
                        ts = parseTimestamp(json.getString("timestamp"));
                    }

                    // Send to Siddhi CEP Engine
                    cepEngine.processHeartRate(patientId, ts, bpm);

                    System.out.printf("[Kafka] Received JSON → patient=%s bpm=%.2f ts=%d%n",
                            patientId, bpm, ts);

                } catch (Exception e) {
                    System.err.println("Error parsing Kafka message: " + record.value() + " → " + e.getMessage());
                }
            }
        }
    }

    /**
     * Robust timestamp parser for ISO-like strings:
     * Handles:
     * - 2025-11-12T07:25:50.051919
     * - 2025-11-12T07:25:50.051919Z
     * - 2025-11-12T07:25:50.051919+05:30
     * Returns epoch milliseconds.
     */
    private long parseTimestamp(String tsStr) {
        if (tsStr == null || tsStr.isEmpty()) return System.currentTimeMillis();

        // Change this to ZoneId.systemDefault() if you prefer Pi’s local timezone
        ZoneId ZONE_FOR_NO_OFFSET = ZoneOffset.UTC;

        try {
            // Full ISO-8601 with Z or offset
            Instant instant = Instant.parse(tsStr);
            return instant.toEpochMilli();
        } catch (DateTimeParseException ignored) {}

        try {
            // Offset datetime (+05:30 etc)
            OffsetDateTime odt = OffsetDateTime.parse(tsStr);
            return odt.toInstant().toEpochMilli();
        } catch (DateTimeParseException ignored) {}

        try {
            // Local datetime (no offset, like your 2025-11-12T07:25:50.051919)
            LocalDateTime ldt = LocalDateTime.parse(tsStr);
            return ldt.atZone(ZONE_FOR_NO_OFFSET).toInstant().toEpochMilli();
        } catch (DateTimeParseException ignored) {}

        System.err.println("Warning: couldn't parse timestamp '" + tsStr + "', using now");
        return System.currentTimeMillis();
    }
}
