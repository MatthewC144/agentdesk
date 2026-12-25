package dev.agentdesk;

import com.zaxxer.hikari.HikariDataSource;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Properties;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.atomic.LongAdder;
import org.postgresql.PGConnection;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import redis.clients.jedis.Jedis;
import redis.clients.jedis.JedisPubSub;

@Component
final class StreamHints {
    enum Mode { poll, shared, pg, redis }

    private static final String CHANNEL = "agentdesk_events";
    private final StreamPages pages;
    private final HikariDataSource db;
    private final int port;
    private final ArrayBlockingQueue<String> pending = new ArrayBlockingQueue<>(256);
    private volatile boolean stopped;
    private volatile Jedis subscriber;
    private Thread listener;
    private Thread publisher;
    final Mode mode;
    volatile boolean ready;
    final LongAdder received = new LongAdder();
    final LongAdder published = new LongAdder();
    final LongAdder dropped = new LongAdder();
    final LongAdder failures = new LongAdder();

    StreamHints(StreamPages pages, HikariDataSource db, @Value("${AD_STREAM_MODE:poll}") Mode mode,
                @Value("${AD_REDIS_PORT:6379}") int port) {
        this.pages = pages;
        this.db = db;
        this.mode = mode;
        this.port = port;
        ready = !enabled();
    }

    private boolean enabled() { return mode == Mode.pg || mode == Mode.redis; }

    @PostConstruct
    void start() {
        if (!enabled()) return;
        listener = Thread.ofPlatform().daemon().name("stream-listener").start(() -> reconnect(true));
        publisher = Thread.ofPlatform().daemon().name("stream-publisher").start(() -> reconnect(false));
    }

    @PreDestroy
    void stop() {
        if (!enabled()) return;
        stopped = true;
        listener.interrupt();
        publisher.interrupt();
        var client = subscriber;
        if (client != null) client.disconnect();
    }

    void afterCommit(String id) {
        if (!enabled()) return;
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
            @Override public void afterCommit() {
                if (!pending.offer(id)) dropped.increment();
            }
        });
    }

    private void receive(String id) {
        received.increment();
        pages.signal(id);
    }

    private void reconnect(boolean listen) {
        while (!stopped) {
            try {
                if (mode == Mode.pg) postgres(listen);
                else redis(listen);
            } catch (SQLException | RuntimeException ex) {
                if (!stopped) failures.increment();
            } catch (InterruptedException ex) {
                return;
            } finally {
                if (listen) ready = false;
            }
            try {
                Thread.sleep(500);
            } catch (InterruptedException ex) {
                return;
            }
        }
    }

    // Keep LISTEN and publication off the application pool. LISTEN is connection-local.
    private void postgres(boolean listen) throws SQLException, InterruptedException {
        var properties = new Properties();
        properties.setProperty("user", db.getUsername());
        properties.setProperty("password", db.getPassword());
        properties.setProperty("connectTimeout", "2");
        properties.setProperty("socketTimeout", "3");
        try (Connection connection = DriverManager.getConnection(db.getJdbcUrl(), properties)) {
            if (listen) {
                try (var statement = connection.createStatement()) {
                    statement.execute("LISTEN " + CHANNEL);
                }
                var pg = connection.unwrap(PGConnection.class);
                ready = true;
                while (!stopped) {
                    for (var notice : pg.getNotifications(500)) receive(notice.getParameter());
                }
            } else {
                try (var statement = connection.prepareStatement("SELECT pg_notify(?, ?)")) {
                    statement.setString(1, CHANNEL);
                    while (!stopped) {
                        statement.setString(2, pending.take());
                        statement.execute();
                        published.increment();
                    }
                }
            }
        }
    }

    private void redis(boolean listen) throws InterruptedException {
        try (var client = new Jedis("127.0.0.1", port, 1000)) {
            if (listen) {
                subscriber = client;
                if (stopped) return;
                client.subscribe(new JedisPubSub() {
                    @Override public void onSubscribe(String channel, int count) { ready = true; }
                    @Override public void onMessage(String channel, String message) { receive(message); }
                }, CHANNEL);
            } else {
                while (!stopped) {
                    client.publish(CHANNEL, pending.take());
                    published.increment();
                }
            }
        } finally {
            if (listen) subscriber = null;
        }
    }
}
