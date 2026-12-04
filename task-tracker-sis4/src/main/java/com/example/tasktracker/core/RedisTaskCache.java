package com.example.tasktracker.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import redis.clients.jedis.JedisPooled;

/** Cache-aside for get-by-ID; DB is authoritative and cache failure degrades to DB. */
public final class RedisTaskCache extends TaskStore implements AutoCloseable {
    private final TaskStore delegate;
    private final JedisPooled redis;
    private final ObjectMapper json=new ObjectMapper().registerModule(new JavaTimeModule());
    private final CircuitBreaker breaker=new CircuitBreaker(3,Duration.ofSeconds(5));
    private final AtomicLong hit=new AtomicLong(),miss=new AtomicLong(),failure=new AtomicLong();
    private final boolean enabled;

    public RedisTaskCache(TaskStore delegate,String redisUrl,boolean enabled){
        this.delegate=delegate;this.enabled=enabled;
        this.redis=enabled?new JedisPooled(redisUrl):null;
    }

    @Override public Task get(String user,String id){
        if(enabled&&breaker.allow()){
            try{
                String value=redis.get(key(user,id));
                breaker.success();
                if(value!=null){hit.incrementAndGet();return json.readValue(value,Task.class);}
                miss.incrementAndGet();
            }catch(Exception ex){failure.incrementAndGet();breaker.failure();}
        }
        Task task=delegate.get(user,id);
        if(enabled&&breaker.allow()){
            try{redis.setex(key(user,id),10,json.writeValueAsString(task));breaker.success();}
            catch(Exception ex){failure.incrementAndGet();breaker.failure();}
        }
        return task;
    }
    @Override public Task create(String user,TaskInput input,String idem){return delegate.create(user,input,idem);}
    @Override public Page list(String user,String status,String dueBefore,int limit,String cursor){return delegate.list(user,status,dueBefore,limit,cursor);}
    @Override public Task update(String user,String id,TaskInput input,long expected){
        Task result=delegate.update(user,id,input,expected);invalidate(user,id);return result;
    }
    @Override public void delete(String user,String id){delegate.delete(user,id);invalidate(user,id);}
    public long hits(){return hit.get();}public long misses(){return miss.get();}public long failures(){return failure.get();}
    private String key(String user,String id){return "task:v1:"+user+":"+id;}
    private void invalidate(String user,String id){
        if(!enabled||!breaker.allow())return;
        try{redis.del(key(user,id));breaker.success();}
        catch(Exception ex){failure.incrementAndGet();breaker.failure();}
    }
    @Override public void close(){if(redis!=null)redis.close();}
}
