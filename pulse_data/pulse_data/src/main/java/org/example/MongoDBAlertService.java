package org.example;

import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import java.util.Date;

public class MongoDBAlertService {
    private final MongoClient mongoClient;
    private final String dbName;
    private final String collectionName;

    public MongoDBAlertService(String mongoUri, String dbName, String collectionName) {
        this.mongoClient = MongoClients.create(mongoUri);
        this.dbName = dbName;
        this.collectionName = collectionName;
        System.out.println("✅ Connected to MongoDB Atlas");
    }

    public void saveAlert(String patientId, String metric, double value, double threshold, String method, long timestamp) {
        MongoDatabase database = mongoClient.getDatabase(dbName);
        MongoCollection<Document> alerts = database.getCollection(collectionName);

        Document alert = new Document()
                .append("patientId", patientId)
                .append("metric", metric)
                .append("value", value)
                .append("threshold", threshold)
                .append("method", method)
                .append("timestamp", new Date(timestamp))
                .append("status", "new")
                .append("createdAt", new Date());

        alerts.insertOne(alert);

        System.out.printf("[⚠️ ALERT] %s | %s: Value=%.2f, Threshold=%.2f (%s)\n",
                patientId, metric, value, threshold, new Date(timestamp));
    }

    public void close() {
        mongoClient.close();
        System.out.println("🛑 MongoDB connection closed.");
    }
}
