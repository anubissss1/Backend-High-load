package com.example.tasktracker.api;

import com.example.tasktracker.core.*;
import com.example.tasktracker.events.*;
import com.example.tasktracker.grpc.GrpcTaskEndpoint;
import com.example.tasktracker.rest.RestTaskEndpoint;
import com.sun.net.httpserver.HttpServer;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerInterceptors;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Statement;
import java.util.concurrent.Executors;

public final class TaskServer {
    private TaskServer() { }
    public static void main(String[] args)throws Exception {
        String role=env("APP_ROLE","api");
        HikariConfig config=new HikariConfig();
        config.setJdbcUrl(env("DB_URL","jdbc:postgresql://localhost:5432/tasks"));
        config.setUsername(env("DB_USER","tasks"));config.setPassword(env("DB_PASSWORD","tasks"));
        config.setMaximumPoolSize(Integer.parseInt(env("DB_POOL_SIZE","10")));
        config.setMinimumIdle(1);config.setConnectionTimeout(1000);config.setValidationTimeout(500);
        config.addDataSourceProperty("socketTimeout","3");
        try(HikariDataSource db=new HikariDataSource(config)){
            if(role.equals("worker")){
                try(TaskEventWorker worker=new TaskEventWorker(db,env("KAFKA_BOOTSTRAP","localhost:9092"),"task-events")){
                    Runtime.getRuntime().addShutdownHook(new Thread(worker::close));worker.run();
                }
                return;
            }
            RedisTaskCache cache=new RedisTaskCache(new JdbcTaskStore(db),env("REDIS_URL","redis://localhost:6379"),
                    Boolean.parseBoolean(env("CACHE_ENABLED","true")));
            OutboxPublisher publisher=new OutboxPublisher(db,env("KAFKA_BOOTSTRAP","localhost:9092"),"task-events");
            Server grpc=ServerBuilder.forPort(9090)
                .addService(ServerInterceptors.intercept(new GrpcTaskEndpoint(cache),GrpcTaskEndpoint.metadataInterceptor()))
                .build().start();
            HttpServer rest=HttpServer.create(new InetSocketAddress(8080),0);
            rest.createContext("/api/v1/tasks",new RestTaskEndpoint(cache));
            rest.createContext("/health/live",exchange->{respond(exchange,200,"alive");});
            rest.createContext("/health/ready",exchange->{
                try(Connection c=db.getConnection();Statement s=c.createStatement()){
                    s.execute("SELECT 1");respond(exchange,200,"ready");
                }catch(Exception error){respond(exchange,503,"database unavailable");}
            });
            rest.createContext("/metrics",exchange->{
                String metrics="# TYPE task_cache_hits_total counter\n"
                   +"task_cache_hits_total "+cache.hits()+"\n"
                   +"# TYPE task_cache_misses_total counter\n"
                   +"task_cache_misses_total "+cache.misses()+"\n"
                   +"# TYPE task_cache_failures_total counter\n"
                   +"task_cache_failures_total "+cache.failures()+"\n";
                respond(exchange,200,metrics);
            });
            rest.setExecutor(Executors.newVirtualThreadPerTaskExecutor());rest.start();publisher.start();
            Runtime.getRuntime().addShutdownHook(new Thread(()->{
                rest.stop(0);grpc.shutdown();publisher.close();cache.close();
            }));
            System.out.println("Task Tracker SIS4: gRPC :9090 | REST :8080 | role="+role);
            grpc.awaitTermination();
        }
    }
    private static String env(String name,String fallback){return System.getenv().getOrDefault(name,fallback);}
    private static void respond(com.sun.net.httpserver.HttpExchange x,int code,String body)throws java.io.IOException{
        byte[] bytes=body.getBytes(StandardCharsets.UTF_8);
        x.getResponseHeaders().set("Content-Type","text/plain; charset=utf-8");
        x.sendResponseHeaders(code,bytes.length);try(var stream=x.getResponseBody()){stream.write(bytes);}
    }
}
