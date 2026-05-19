package com.example;

import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Properties;


public class Producerwithcallback {

    private static  final Logger log= LoggerFactory.getLogger(Producerwithcallback.class.getSimpleName());

    public static void main(String[] args) {
        System.out.println("Hello, World!");
        log.info("Hello world");

        Properties properties=new Properties();
        properties.setProperty("bootstrap.servers","127.0.0.1:9092");
        properties.setProperty("key.serializer", StringSerializer.class.getName());
        properties.setProperty("value.serializer", StringSerializer.class.getName());


        KafkaProducer<String,String> producer= new KafkaProducer<>(properties);


        ProducerRecord<String,String> producerRecord= new ProducerRecord<>("java","alo");

        producer.send(producerRecord, new Callback() {
            @Override
            public void onCompletion(RecordMetadata recordMetadata, Exception e) {
                if (e==null)
                {
                    log.info("Received new metadata\n"+
                            "Topic:" +recordMetadata.topic() + "\n" +
                                    "Partition:" +recordMetadata.partition() + "\n" +
                                    "offset:" +recordMetadata.offset() + "\n" +
                                    "Timestamp:" +recordMetadata.timestamp() + "\n"
                            );
                }
                else{

                }
            }
        });
        producer.close();





    }
}