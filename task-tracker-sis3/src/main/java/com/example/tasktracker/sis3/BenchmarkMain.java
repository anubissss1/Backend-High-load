package com.example.tasktracker.sis3;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.SplittableRandom;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Database-only load generator. It does NOT benchmark gRPC/HTTP transport.
 * Read: 80% (filtered list); write: 20% (optimistic UPDATE).
 */
public final class BenchmarkMain {
    private static final List<String> VALID_VARIANTS = List.of("baseline", "indexed", "partitioned");
    private static final String FILTER = "SELECT id, title, status, due_at FROM %s "
            + "WHERE user_id=? AND status=? AND due_at < ? ORDER BY due_at,id LIMIT 25";
    private static final String UPDATE = "UPDATE %s SET priority=(priority+1)%%6, "
            + "version=version+1,updated_at=clock_timestamp() WHERE user_id=? AND id=?";

    private BenchmarkMain() { }

    public static void main(String[] args) throws Exception {
        if (args.length < 1 || !VALID_VARIANTS.contains(args[0])) {
            System.err.println("Usage: mvn exec:java -Dexec.args=\"baseline|indexed|partitioned [seconds=20] [threads=16] [rps=2000] [warmup=5]\"");
            System.exit(2);
        }
        String variant = args[0];
        int seconds = positiveInt(args, 1, 20);
        int threads = positiveInt(args, 2, 16);
        int rps = positiveInt(args, 3, 2000);
        int warmup = nonnegativeInt(args, 4, 5);
        String table = "tasks_" + variant;  // Whitelisted names only; NOT user-provided SQL.
        String jdbcUrl = env("DB_URL", "jdbc:postgresql://localhost:5432/tasktracker");

        try (HikariDataSource pool = pool(jdbcUrl, threads)) {
            SeedInfo seed = readSeedInfo(pool);
            System.out.printf(Locale.ROOT, "Variant=%s rows=%d users=%d duration=%ds threads=%d target_rps=%d warmup=%ds%n",
                    variant, (long) seed.users * seed.tasksPerUser, seed.users, seconds, threads, rps, warmup);
            if (warmup > 0) {
                runPhase(pool, table, seed, threads, rps, warmup, false);
            }
            Result result = runPhase(pool, table, seed, threads, rps, seconds, true);
            result.print(variant, threads, rps);
            result.save(Path.of("results", "benchmarks.csv"), variant, threads, rps);
        }
    }

    private static int positiveInt(String[] args, int index, int defaultValue) {
        int value = args.length > index ? Integer.parseInt(args[index]) : defaultValue;
        if (value <= 0) throw new IllegalArgumentException("Argument " + index + " must be positive");
        return value;
    }

    private static int nonnegativeInt(String[] args, int index, int defaultValue) {
        int value = args.length > index ? Integer.parseInt(args[index]) : defaultValue;
        if (value < 0) throw new IllegalArgumentException("Argument " + index + " cannot be negative");
        return value;
    }

    private static String env(String name, String fallback) {
        String value = System.getenv(name);
        return value == null || value.isBlank() ? fallback : value;
    }

    private static HikariDataSource pool(String url, int threads) {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl(url);
        config.setUsername(env("DB_USER", "tracker"));
        config.setPassword(env("DB_PASSWORD", "tracker_dev_only"));
        config.setMaximumPoolSize(Math.min(threads, 32));
        config.setMinimumIdle(Math.min(threads, 4));
        config.setConnectionTimeout(1500);
        config.setValidationTimeout(1000);
        config.setPoolName("sis3-benchmark");
        config.addDataSourceProperty("ApplicationName", "sis3-benchmark");
        return new HikariDataSource(config);
    }

    private static SeedInfo readSeedInfo(HikariDataSource pool) throws SQLException {
        try (Connection c = pool.getConnection();
             PreparedStatement st = c.prepareStatement("SELECT users_count,tasks_per_user FROM seed_info WHERE seed_name='all'");
             ResultSet rs = st.executeQuery()) {
            if (!rs.next()) throw new IllegalStateException("Seed data missing: run scripts/setup.sh first");
            return new SeedInfo(rs.getInt(1), rs.getInt(2));
        }
    }

    private static Result runPhase(HikariDataSource pool, String table, SeedInfo seed,
                                   int threads, int rps, int seconds, boolean record) throws Exception {
        long start = System.nanoTime();
        long end = start + seconds * 1_000_000_000L;
        long spacing = Math.max(1L, 1_000_000_000L / rps);
        AtomicLong nextSlot = new AtomicLong(start);
        AtomicInteger counter = new AtomicInteger();
        List<Long> readTimes = java.util.Collections.synchronizedList(new ArrayList<>());
        List<Long> writeTimes = java.util.Collections.synchronizedList(new ArrayList<>());
        AtomicInteger errors = new AtomicInteger();
        AtomicInteger operations = new AtomicInteger();
        CountDownLatch done = new CountDownLatch(threads);
        ExecutorService executor = Executors.newFixedThreadPool(threads);

        for (int worker = 0; worker < threads; worker++) {
            final int workerId = worker;
            executor.execute(() -> {
                SplittableRandom random = new SplittableRandom(0x56789 + workerId);
                try (Connection connection = pool.getConnection();
                     PreparedStatement reads = connection.prepareStatement(FILTER.formatted(table));
                     PreparedStatement writes = connection.prepareStatement(UPDATE.formatted(table))) {
                    // Fail fast for blocked database requests; timeouts count as errors.
                    reads.setQueryTimeout(2);
                    writes.setQueryTimeout(2);
                    while (true) {
                        long scheduled = nextSlot.getAndAdd(spacing);
                        if (scheduled >= end) break;
                        long wait;
                        while ((wait = scheduled - System.nanoTime()) > 0L) {
                            java.util.concurrent.locks.LockSupport.parkNanos(Math.min(wait, 2_000_000L));
                        }
                        int number = counter.getAndIncrement();
                        boolean read = number % 5 != 0; // exact 80% reads when no errors
                        int user = random.nextInt(1, seed.users + 1);
                        long beginning = System.nanoTime();
                        try {
                            if (read) {
                                reads.setInt(1, user);
                                reads.setString(2, "TODO");
                                reads.setObject(3, java.time.OffsetDateTime.parse("2027-06-01T00:00:00Z"));
                                try (ResultSet rs = reads.executeQuery()) {
                                    while (rs.next()) { rs.getLong(1); }
                                }
                            } else {
                                writes.setInt(1, user);
                                writes.setLong(2, (long) (user - 1) * seed.tasksPerUser
                                        + random.nextInt(1, seed.tasksPerUser + 1));
                                if (writes.executeUpdate() != 1) errors.incrementAndGet();
                            }
                            if (record) (read ? readTimes : writeTimes).add(System.nanoTime() - beginning);
                        } catch (SQLException exception) {
                            errors.incrementAndGet();
                            if (errors.get() <= 3) System.err.println("Query error: " + exception.getMessage());
                        }
                        operations.incrementAndGet();
                    }
                } catch (SQLException exception) {
                    errors.incrementAndGet();
                    System.err.println("Connection failure: " + exception.getMessage());
                } finally {
                    done.countDown();
                }
            });
        }
        done.await();
        executor.shutdown();
        double elapsedSeconds = (System.nanoTime() - start) / 1e9;
        return new Result(readTimes, writeTimes, errors.get(), operations.get(), elapsedSeconds);
    }

    private record SeedInfo(int users, int tasksPerUser) { }

    private static final class Result {
        final List<Long> readTimes;
        final List<Long> writeTimes;
        final int errors;
        final int operations;
        final double elapsed;

        Result(List<Long> readTimes, List<Long> writeTimes, int errors, int operations, double elapsed) {
            this.readTimes = readTimes;
            this.writeTimes = writeTimes;
            this.errors = errors;
            this.operations = operations;
            this.elapsed = elapsed;
        }

        void print(String variant, int threads, int targetRps) {
            System.out.printf(Locale.ROOT, "%-12s completed=%d errors=%d achieved_rps=%.1f%n",
                    variant, operations, errors, operations / elapsed);
            System.out.println("Op     count     p50_ms      p95_ms      p99_ms");
            line("read", readTimes);
            line("write", writeTimes);
        }

        void line(String type, List<Long> values) {
            System.out.printf(Locale.ROOT, "%-5s %7d %10.3f %11.3f %11.3f%n", type, values.size(),
                    percentile(values, 0.50), percentile(values, 0.95), percentile(values, 0.99));
        }

        void save(Path file, String variant, int threads, int targetRps) throws IOException {
            Files.createDirectories(file.getParent());
            boolean existing = Files.exists(file);
            StringBuilder content = new StringBuilder();
            if (!existing) content.append("timestamp,variant,operation,threads,target_rps,achieved_rps,completed,errors,p50_ms,p95_ms,p99_ms,elapsed_s\n");
            for (String operation : List.of("read", "write")) {
                List<Long> values = operation.equals("read") ? readTimes : writeTimes;
                content.append(String.format(Locale.ROOT, "%s,%s,%s,%d,%d,%.2f,%d,%d,%.4f,%.4f,%.4f,%.3f%n",
                        Instant.now(), variant, operation, threads, targetRps, operations / elapsed,
                        values.size(), errors, percentile(values, 0.50), percentile(values, 0.95),
                        percentile(values, 0.99), elapsed));
            }
            Files.writeString(file, content, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        }

        private static double percentile(List<Long> source, double fraction) {
            if (source.isEmpty()) return Double.NaN;
            long[] sorted = source.stream().mapToLong(Long::longValue).toArray();
            Arrays.sort(sorted);
            int index = (int) Math.ceil(fraction * sorted.length) - 1;
            return sorted[Math.max(0, Math.min(index, sorted.length - 1))] / 1_000_000.0;
        }
    }
}
