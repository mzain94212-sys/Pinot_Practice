package com.analytics;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;
import com.google.gson.Gson;

import java.util.Properties;
import java.util.Random;

public class App {

    static Gson gson = new Gson();
    static Random random = new Random();

    public static void main(String[] args) throws Exception {

        String topic = "website-events";

        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        String[] countries = {"PK", "US", "IN", "UK"};
        String[] devices = {"mobile", "desktop"};
        String[] pages = {"/home", "/product", "/search", "/checkout"};

        while (true) {

            int userId = random.nextInt(1000);

            Event event = new Event(
                    userId,
                    countries[random.nextInt(countries.length)],
                    devices[random.nextInt(devices.length)],
                    pages[random.nextInt(pages.length)],
                    System.currentTimeMillis()
            );

            String json = gson.toJson(event);
            
            ProducerRecord<String, String> record =
                    new ProducerRecord<>(topic, json);

            producer.send(record);

            System.out.println("Sent: " + json);

            Thread.sleep(1000);
        }
    }

    static class Event {
        int userId;
        String country;
        String device;
        String page;
        long timestamp;

        public Event(int userId, String country, String device, String page, long timestamp) {
            this.userId = userId;
            this.country = country;
            this.device = device;
            this.page = page;
            this.timestamp = timestamp;
        }
    }
}