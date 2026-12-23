package ticket;

import java.util.concurrent.TimeUnit;
import org.springframework.context.annotation.*;
import org.springframework.stereotype.Component;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.config.TopicBuilder;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.*;

@Component
@Profile({"worker","demo"})
class Dispatch {
    private static final Logger log = LoggerFactory.getLogger(Dispatch.class);
    private final Ledger ledger;
    private final KafkaTemplate<String,String> kafka;
    private final boolean demo;

    private final org.springframework.jdbc.core.JdbcTemplate db;
    Dispatch(org.springframework.jdbc.core.JdbcTemplate db, Ledger ledger, KafkaTemplate<String,String> kafka, org.springframework.core.env.Environment env) {
        this.ledger=ledger;
        this.db=db;
        this.kafka=kafka;
        demo=env.matchesProfiles("demo");
    }

    @Scheduled(fixedDelay=100)
    void publish() {
        var ids = db.queryForList("SELECT order_id FROM outbox ORDER BY seq LIMIT 100",String.class);
        if (ids.isEmpty()) return;
        try {
            if (demo) ids.forEach(ledger::confirm);
            else {
                var futures = ids.stream().map(id -> kafka.send("reservations",id,id)).toList();
                for (var result : futures) result.get(5,TimeUnit.SECONDS);
            }
            // A crash before deletion can cause redelivery. Confirmation is conditional.
            db.batchUpdate("DELETE FROM outbox WHERE order_id=?",ids,100,
                    (ps,id) -> ps.setString(1,id));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.warn("Outbox retained for retry",e);
        }
    }
}

@Component
@Profile("worker")
class Confirmation {
    private final Ledger ledger;
    Confirmation(Ledger ledger) { this.ledger=ledger; }

    @Bean NewTopic reservations() {
        return TopicBuilder.name("reservations").partitions(6).replicas(1).build();
    }

    @Bean org.springframework.kafka.listener.DefaultErrorHandler retryHandler() {
        return new org.springframework.kafka.listener.DefaultErrorHandler(
            new org.springframework.util.backoff.FixedBackOff(1000,Long.MAX_VALUE));
    }

    @KafkaListener(topics="reservations",groupId="ticket-confirm",concurrency="3")
    void consume(String id) { ledger.confirm(id); }
}

