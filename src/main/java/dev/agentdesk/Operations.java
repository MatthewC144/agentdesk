package dev.agentdesk;

import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.MeterRegistry;
import java.lang.management.ManagementFactory;
import java.util.List;
import java.util.Map;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
final class Operations {
    private final JdbcTemplate db;
    private final HikariDataSource pool;
    private final WriteAdmission admission;
    private final EventStream streams;

    Operations(JdbcTemplate db, HikariDataSource pool, WriteAdmission admission,
               EventStream streams, MeterRegistry meters) {
        this.db = db;
        this.pool = pool;
        this.admission = admission;
        this.streams = streams;
        meters.gauge("agentdesk.sse.active", streams, EventStream::active);
        meters.gauge("agentdesk.write.lanes", admission, a -> a.metrics().trackedRuns());
        for (String kind : List.of("admitted","rejected","lock_timeout")) {
            meters.more().counter("agentdesk.writes", List.of(io.micrometer.core.instrument.Tag.of("kind",kind)),
                admission, a -> switch (kind) {
                    case "admitted" -> a.metrics().admittedWrites();
                    case "rejected" -> a.metrics().admissionRejections();
                    default -> a.metrics().lockTimeouts();
                });
        }
    }

    @GetMapping("/ops/overview")
    Map<String,Object> overview() {
        var ids = db.queryForList("SELECT run_id FROM ad_run ORDER BY run_id LIMIT 50", String.class);
        var stats = pool.getHikariPoolMXBean();
        var heap = ManagementFactory.getMemoryMXBean().getHeapMemoryUsage();
        return Map.of("runIds",ids, "writes",admission.metrics(), "subscribers",streams.active(),
                "connections",stats.getActiveConnections(), "waiting",stats.getThreadsAwaitingConnection(),
                "poolLimit",pool.getMaximumPoolSize(), "heapBytes",heap.getUsed(), "heapMax",heap.getMax(),
                "uptimeMs",ManagementFactory.getRuntimeMXBean().getUptime());
    }
}
