package com.example.tasktracker.core;

import com.zaxxer.hikari.HikariDataSource;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.sql.*;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.UUID;

import static com.example.tasktracker.core.TaskException.Kind.*;

/** Shared durable storage; all API pods point to the same PostgreSQL. */
public final class JdbcTaskStore extends TaskStore {
    private final HikariDataSource db;

    public JdbcTaskStore(HikariDataSource db) { this.db = db; }

    @Override
    public Task create(String userId, TaskInput input, String key) {
        checkInput(input);
        if (key == null || key.isBlank()) throw new TaskException(INVALID, "Idempotency-Key is required");
        String fingerprint = fingerprint(input);
        try (Connection c = db.getConnection()) {
            c.setAutoCommit(false);
            try {
                // Serialize competing writes for the same tenant/key across all pods.
                try (PreparedStatement lock = c.prepareStatement("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))")) {
                    lock.setString(1, userId + ":" + key);
                    lock.execute();
                }
                try (PreparedStatement existing = c.prepareStatement("SELECT fingerprint, task_id FROM idempotency_keys WHERE user_id=? AND idem_key=?")) {
                    existing.setString(1, userId); existing.setString(2, key);
                    try (ResultSet r = existing.executeQuery()) {
                        if (r.next()) {
                            if (!r.getString(1).equals(fingerprint)) throw new TaskException(CONFLICT, "Idempotency key reused with different content");
                            Task result = getInConnection(c, userId, r.getString(2));
                            c.commit();
                            return result;
                        }
                    }
                }
                String id = UUID.randomUUID().toString();
                try (PreparedStatement p = c.prepareStatement("INSERT INTO tasks(id,user_id,title,description,status,priority,due_at) VALUES (?::uuid,?,?,?,?,?,?)")) {
                    p.setString(1,id); p.setString(2,userId);p.setString(3,input.title().trim());
                    p.setString(4,empty(input.description()));p.setString(5,status(input.status()));p.setInt(6,input.priority());
                    nullableTimestamp(p,7,input.dueAt());p.executeUpdate();
                }
                try (PreparedStatement p = c.prepareStatement("INSERT INTO idempotency_keys(user_id,idem_key,fingerprint,task_id) VALUES (?,?,?,?::uuid)")) {
                    p.setString(1,userId);p.setString(2,key);p.setString(3,fingerprint);p.setString(4,id);p.executeUpdate();
                }
                outbox(c, id, userId, "TASK_CREATED");
                Task task = getInConnection(c,userId,id);
                c.commit(); return task;
            } catch (RuntimeException | SQLException e) { c.rollback(); throw e; }
        } catch (SQLException e) { throw dbError(e); }
    }

    @Override public Task get(String userId, String id) {
        try (Connection c=db.getConnection()) { return getInConnection(c,userId,id); }
        catch(SQLException e) { throw dbError(e); }
    }

    @Override public Page list(String userId,String status,String dueBefore,int requestedLimit,String cursor) {
        int limit=requestedLimit==0?50:requestedLimit;
        if(limit<1||limit>100) throw new TaskException(INVALID,"limit must be between 1 and 100");
        String normalized=status==null||status.isBlank()?"":status(status);

        try {
            StringBuilder sql=new StringBuilder("SELECT * FROM tasks WHERE user_id=?");
            if(!normalized.isBlank())sql.append(" AND status=?");
            if(dueBefore!=null&&!dueBefore.isBlank())sql.append(" AND due_at < ?");
            if(cursor!=null&&!cursor.isBlank())sql.append(" AND id > ?::uuid");
            sql.append(" ORDER BY id LIMIT ?");
            try(Connection c=db.getConnection();PreparedStatement p=c.prepareStatement(sql.toString())) {
                int position=1;
                p.setString(position++,userId);
                if(!normalized.isBlank())p.setString(position++,normalized);
                if(dueBefore!=null&&!dueBefore.isBlank())p.setTimestamp(position++,Timestamp.from(Instant.parse(dueBefore)));
                if(cursor!=null&&!cursor.isBlank())p.setString(position++,cursor);
                p.setInt(position,limit+1);
                List<Task> results=new ArrayList<>();
                try(ResultSet rs=p.executeQuery()){while(rs.next())results.add(map(rs));}
                boolean more=results.size()>limit;
                List<Task> items=List.copyOf(results.subList(0,Math.min(limit,results.size())));
                return new Page(items,more?items.getLast().id():"");
            }
        } catch(SQLException e){throw dbError(e);} catch(IllegalArgumentException e){throw new TaskException(INVALID,"Invalid date or cursor");}
    }

    @Override public Task update(String userId,String id,TaskInput input,long expectedVersion) {
        checkInput(input);
        if(expectedVersion<=0)throw new TaskException(INVALID,"expected_version must be positive");
        try(Connection c=db.getConnection()) {
            c.setAutoCommit(false);
            try {
                int affected;
                try(PreparedStatement p=c.prepareStatement("UPDATE tasks SET title=?,description=?,status=?,priority=?,due_at=?,version=version+1,updated_at=now() WHERE id=?::uuid AND user_id=? AND version=?")) {
                    p.setString(1,input.title().trim());p.setString(2,empty(input.description()));p.setString(3,status(input.status()));
                    p.setInt(4,input.priority());nullableTimestamp(p,5,input.dueAt());p.setString(6,id);p.setString(7,userId);p.setLong(8,expectedVersion);
                    affected=p.executeUpdate();
                }
                if(affected==0){getInConnection(c,userId,id);throw new TaskException(CONFLICT,"Version mismatch");}
                outbox(c,id,userId,"TASK_UPDATED");
                Task t=getInConnection(c,userId,id);c.commit();return t;
            }catch(RuntimeException|SQLException e){c.rollback();throw e;}
        }catch(SQLException e){throw dbError(e);}
    }

    @Override public void delete(String userId,String id) {
        try(Connection c=db.getConnection()) {
            c.setAutoCommit(false);
            try{
                int affected;
                try(PreparedStatement p=c.prepareStatement("DELETE FROM tasks WHERE id=?::uuid AND user_id=?")){
                    p.setString(1,id);p.setString(2,userId);affected=p.executeUpdate();
                }
                if(affected==0)throw new TaskException(NOT_FOUND,"Task not found");
                outbox(c,id,userId,"TASK_DELETED");c.commit();
            }catch(RuntimeException|SQLException e){c.rollback();throw e;}
        }catch(SQLException e){throw dbError(e);}
    }

    private Task getInConnection(Connection c,String user,String id)throws SQLException {
        try(PreparedStatement p=c.prepareStatement("SELECT * FROM tasks WHERE user_id=? AND id=?::uuid")){
            p.setString(1,user);p.setString(2,id);
            try(ResultSet r=p.executeQuery()){
                if(!r.next())throw new TaskException(NOT_FOUND,"Task not found");
                return map(r);
            }
        }
    }

    private static Task map(ResultSet rs)throws SQLException {
        Timestamp due=rs.getTimestamp("due_at");
        return new Task(rs.getString("id"),rs.getString("user_id"),rs.getString("title"),rs.getString("description"),
            rs.getString("status"),rs.getInt("priority"),due==null?"":due.toInstant().toString(),
            rs.getTimestamp("created_at").toInstant(),rs.getTimestamp("updated_at").toInstant(),rs.getLong("version"));
    }

    private static void outbox(Connection c,String taskId,String userId,String type)throws SQLException {
        try(PreparedStatement p=c.prepareStatement("INSERT INTO task_outbox(task_id,user_id,event_type) VALUES(?::uuid,?,?)")){
            p.setString(1,taskId);p.setString(2,userId);p.setString(3,type);p.executeUpdate();
        }
    }
    private static void checkInput(TaskInput input){
        if(input==null||input.title()==null||input.title().isBlank()||input.title().length()>255)
            throw new TaskException(INVALID,"title must be 1..255 characters");
        status(input.status());
        if(input.priority()<0||input.priority()>5)throw new TaskException(INVALID,"priority must be 0..5");
        if(input.dueAt()!=null&&!input.dueAt().isBlank()){
            try{Instant.parse(input.dueAt());}catch(RuntimeException e){throw new TaskException(INVALID,"Invalid due_at timestamp");}
        }
    }
    private static String status(String s){
        String v=s==null||s.isBlank()?"TODO":s;
        if(!List.of("TODO","IN_PROGRESS","DONE").contains(v))throw new TaskException(INVALID,"Unknown status");
        return v;
    }
    private static String empty(String s){return s==null?"":s;}
    private static void nullableTimestamp(PreparedStatement p,int pos,String value)throws SQLException {
        if(value==null||value.isBlank())p.setNull(pos,Types.TIMESTAMP_WITH_TIMEZONE);
        else p.setTimestamp(pos,Timestamp.from(Instant.parse(value)));
    }
    private static String fingerprint(TaskInput input){
        try{
            MessageDigest digest=MessageDigest.getInstance("SHA-256");
            byte[] bytes=(input.title().trim()+"\0"+empty(input.description())+"\0"+status(input.status())+"\0"+input.priority()+"\0"+empty(input.dueAt())).getBytes(StandardCharsets.UTF_8);
            return HexFormat.of().formatHex(digest.digest(bytes));
        }catch(Exception e){throw new IllegalStateException(e);}
    }
    private static IllegalStateException dbError(SQLException e){return new IllegalStateException("Database temporarily unavailable",e);}
}
