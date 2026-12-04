package com.example.tasktracker.events;

import com.zaxxer.hikari.HikariDataSource;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;
import java.sql.*;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

/** Transactional outbox: DB commit happens before Kafka publish; duplicates are possible. */
public final class OutboxPublisher implements AutoCloseable {
    private final HikariDataSource db;
    private final KafkaProducer<String,String> kafka;
    private final ScheduledExecutorService executor=Executors.newSingleThreadScheduledExecutor();
    private final String topic;
    private final ObjectMapper json=new ObjectMapper();

    public OutboxPublisher(HikariDataSource db,String brokers,String topic){
        this.db=db;this.topic=topic;
        Properties props=new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,brokers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG,"all");props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,"true");
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION,"5");
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG,"1000");props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG,"2000");
        this.kafka=new KafkaProducer<>(props);
    }
    public void start(){executor.scheduleWithFixedDelay(this::publishSafely,0,200,TimeUnit.MILLISECONDS);}
    private void publishSafely(){try{publishBatch();}catch(Exception e){System.err.println("Outbox publish failed; will retry: "+e.getMessage());}}
    public void publishBatch()throws Exception {
        try(Connection c=db.getConnection()){
            c.setAutoCommit(false);
            try(PreparedStatement p=c.prepareStatement("SELECT event_id,task_id,user_id,event_type FROM task_outbox WHERE published_at IS NULL ORDER BY event_id LIMIT 50 FOR UPDATE SKIP LOCKED");
                ResultSet rs=p.executeQuery()){
                while(rs.next()){
                    long eventId=rs.getLong(1);
                    String taskId=rs.getString(2);String userId=rs.getString(3);String eventType=rs.getString(4);
                    // Stable event_id makes consumer deduplication possible.
                    String message=json.writeValueAsString(Map.of("eventId",eventId,"taskId",taskId,"userId",userId,"type",eventType));
                    kafka.send(new ProducerRecord<>(topic,taskId,message)).get(3,TimeUnit.SECONDS);
                    try(PreparedStatement update=c.prepareStatement("UPDATE task_outbox SET published_at=now() WHERE event_id=?")){
                        update.setLong(1,eventId);update.executeUpdate();
                    }
                }
                c.commit();
            }catch(Exception e){c.rollback();throw e;}
        }
    }
    @Override public void close(){executor.shutdownNow();kafka.close(Duration.ofSeconds(2));}
}
