package dev.agentdesk;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.jdbc.core.JdbcTemplate;

import java.util.Map;

@SpringBootApplication
@RestController
public class AgentDesk {
    private final JdbcTemplate db;

    private final WriteAdmission admission;

    AgentDesk(JdbcTemplate db, WriteAdmission admission) {
        this.admission = admission;
        this.db = db;
    }

    public static void main(String[] args) {
        SpringApplication.run(AgentDesk.class, args);
    }

    @GetMapping("/metrics")
    WriteAdmission.Metrics metrics() {
        return admission.metrics();
    }

    @GetMapping("/health")
    Map<String, Object> health() {
        return Map.of("service", "agentdesk", "database", db.queryForObject("SELECT 1", Integer.class));
    }
}
