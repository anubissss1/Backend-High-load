package com.example.tasktracker.events;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.*;
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

/** At-least-once delivery plus database deduplication of each event. */
public final class TaskEventWorker implements AutoCloseable {
    private final HikariDataSource db;
    private final KafkaConsumer<String,String> consumer;
    private final ObjectMapper json=new ObjectMapper();
    private volatile boolean running=true;
    public TaskEventWorker(HikariDataSource db,String brokers,String topic){
        this.db=db;
        Properties props=new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,brokers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG,"task-notifications-v1");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,"false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,"earliest");
        consumer=new KafkaConsumer<>(props);consumer.subscribe(List.of(topic));
    }
    public void run(){
        try {
        while(running){
            try{
                ConsumerRecords<String,String> records=consumer.poll(Duration.ofMillis(500));
                for(ConsumerRecord<String,String> record:records){
                    try {process(record.value());}
                    catch(Exception failure){
                        consumer.seek(new TopicPartition(record.topic(),record.partition()),record.offset());
                        throw failure;
                    }
                }
                if(!records.isEmpty())consumer.commitSync();
            }catch(Exception e){System.err.println("Worker processing failed (offset not committed): "+e.getMessage());
                try{Thread.sleep(500);}catch(InterruptedException interrupted){Thread.currentThread().interrupt();break;}
            }
        }
        } finally { consumer.close(); }
    }
    private void process(String payload)throws Exception {
        JsonNode event=json.readTree(payload);
        long eventId=event.path("eventId").asLong();
        String user=event.path("userId").asText();
        String message=event.path("type").asText()+" "+event.path("taskId").asText();
        try(Connection c=db.getConnection()){
            c.setAutoCommit(false);
            try(PreparedStatement p=c.prepareStatement("INSERT INTO processed_events(event_id) VALUES (?) ON CONFLICT DO NOTHING")){
                p.setLong(1,eventId);
                if(p.executeUpdate()==1){
                    try(PreparedStatement notice=c.prepareStatement("INSERT INTO task_notifications(event_id,user_id,message) VALUES (?,?,?)")){
                        notice.setLong(1,eventId);notice.setString(2,user);notice.setString(3,message);notice.executeUpdate();
                    }
                }
                c.commit();
            }catch(Exception e){c.rollback();throw e;}
        }
    }
    @Override public void close(){running=false;consumer.wakeup();}
}
