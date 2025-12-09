package org.example;

public class Main {
    public static void main(String[] args) {

        // ⬇⬇ UPDATED: MongoDB running on your Windows laptop (hotspot IP = 172.20.10.3)
        MongoDBAlertService alertService = new MongoDBAlertService(
                "mongodb+srv://amarrspam_db_user:171819@cluster0.jfkmtkf.mongodb.net/?retryWrites=true&w=majority&appName=Cluster",
                "health_monitoring",
                "bpm_alerts"
        );

        // CEP engine for BPM event processing
        CEP4HFPEngine cepEngine = new CEP4HFPEngine(10, 15.0, alertService);
        cepEngine.initialize();

        // Kafka consumer for Pulse Sensor data
        KafkaHeartRateConsumer consumer = new KafkaHeartRateConsumer("localhost:9092", cepEngine);
        new Thread(consumer).start();

        // Graceful shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutting down...");
            cepEngine.shutdown();
            alertService.close();
        }));
    }
}
